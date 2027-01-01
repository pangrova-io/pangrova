package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.Status;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.HexFormat;
import java.util.Objects;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Single-shot privilege DDL and read-only resolution of the identical original request. */
@Internal
public final class PrivilegeAuthorityClient {
    private static final int MAX_NAME_UNITS = 255;
    private static final int MAX_ACTOR_UNITS = 512;
    private static final int MAX_NAME_BYTES = 3 * MAX_NAME_UNITS;
    private static final int MAX_ACTOR_BYTES = 3 * MAX_ACTOR_UNITS;
    private static final byte[] STATEMENT = ascii("PANGROVA-META-ORIGINAL-PRIVILEGE-DDL-V17\0");
    private static final byte[] OPERATION = ascii("PANGROVA-META-ORIGINAL-PRIVILEGE-OP-V17\0");
    private final Channel channel;
    private final ReadRoute route;
    private final String certificate;

    PrivilegeAuthorityClient(Channel channel, MetaRoute route, String certificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.certificate = certificate;
        digestBytes(certificate);
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw new IllegalArgumentException("Expected the security source route");
        }
    }

    public sealed interface Action permits Change, Inspect {}

    public record Inspect(UUID requestId) implements Action {
        public Inspect {
            Objects.requireNonNull(requestId);
        }
    }

    public enum Operation { GRANT, REVOKE, REVOKE_GRANT_OPTION }

    public record Change(Operation operation, boolean withGrantOption, boolean cascade, String objectType,
            String catalog, String schema, String object, Set<String> privileges, Set<String> roles) implements Action {
        public Change {
            Objects.requireNonNull(operation);
            privileges = Set.copyOf(privileges);
            roles = Set.copyOf(roles);
            if (privileges.isEmpty() || roles.isEmpty() || (long) privileges.size() * roles.size() > 256
                    || (operation == Operation.GRANT ? cascade : withGrantOption)) {
                throw new IllegalArgumentException("Invalid privilege change");
            }
        }

        private void write(DataOutputStream out) throws IOException {
            if (operation == Operation.GRANT) {
                out.writeByte(1);
                out.writeBoolean(withGrantOption);
            } else {
                out.writeByte(2);
                out.writeBoolean(operation == Operation.REVOKE_GRANT_OPTION);
                out.writeBoolean(cascade);
            }
            text(out, objectType, MAX_NAME_BYTES);
            text(out, catalog, MAX_NAME_BYTES);
            out.writeBoolean(schema != null);
            if (schema != null) text(out, schema, MAX_NAME_BYTES);
            out.writeBoolean(object != null);
            if (object != null) text(out, object, MAX_NAME_BYTES);
            names(out, privileges);
            names(out, roles);
        }

        private static void names(DataOutputStream out, Set<String> values) throws IOException {
            List<String> ordered = values.stream().sorted((a, b) -> Arrays.compareUnsigned(
                    a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8))).toList();
            out.writeShort(ordered.size());
            for (var name : ordered) text(out, name, MAX_NAME_BYTES);
        }
    }

    public record Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, String tenant,
            String actor, long authorizationRevision, Action action) {
        public Intent {
            Objects.requireNonNull(owner);
            digestBytes(acceptanceSha256);
            Objects.requireNonNull(action);
            if (authorizationRevision <= 0 || tenant.isBlank() || tenant.length() > MAX_NAME_UNITS
                    || actor.isBlank() || actor.length() > MAX_ACTOR_UNITS) {
                throw new IllegalArgumentException("Invalid privilege identity");
            }
        }

        private byte[] body() {
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, owner);
                out.write(digestBytes(acceptanceSha256));
                text(out, tenant, MAX_NAME_BYTES);
                text(out, actor, MAX_ACTOR_BYTES);
                out.writeLong(authorizationRevision);
                if (action instanceof Inspect inspect) {
                    out.writeByte(3);
                    text(out, inspect.requestId().toString(), MAX_NAME_BYTES);
                } else {
                    ((Change) action).write(out);
                }
            });
        }

        public String statementSha256() {
            return HexFormat.of().formatHex(hash(STATEMENT, body()));
        }

        SourceAuthorityMutationRequest request(ReadRoute route, Instant deadline) {
            var operation = ByteString.copyFrom(hash(OPERATION,
                    encode(out -> text(out, owner.anchor().executionId(), 128))));
            var encoded = SourcePublicationIntentCodec.command(
                    SourceIntentKind.SOURCE_INTENT_KIND_PRIVILEGE_VALUE, operation, body(), deadline);
            return SourceAuthorityChecks.original(route, operation, encoded.intentSha256(), deadline)
                    .setPrivilege(encoded.envelope()).build();
        }
    }

    public sealed interface Result permits Committed, Rejected, Unconfirmed {}

    public record Outcome(long authorizationRevision, int changedGrants, Instant recordedAt) {}

    public record Committed(Optional<Outcome> original, long appliedRevision) implements Result {}

    public record Rejected(Reason reason) implements Result {}

    public record Unconfirmed() implements Result {}

    static Committed checked(SourceAuthorityMutationRequest request, Intent intent,
            SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        var outcome = receipt.getPrivilege();
        boolean inspect = intent.action() instanceof Inspect;
        if (!outcome.hasConfirmed()) throw invalid("Missing privilege receipt status");
        if (!outcome.getConfirmed()) {
            if (!inspect || outcome.hasAuthorizationRevision() || outcome.hasChangedGrants()
                    || outcome.hasRecordedAt()) {
                throw invalid("Inconsistent unconfirmed privilege receipt");
            }
            return new Committed(Optional.empty(), receipt.getAppliedRevision());
        }
        long revision = outcome.getAuthorizationRevision();
        int changed = outcome.getChangedGrants();
        if (!outcome.hasAuthorizationRevision() || revision <= 0 || !outcome.hasChangedGrants() || changed < 0
                || !outcome.hasRecordedAt() || (inspect ? revision > intent.authorizationRevision()
                        : changed == 0 ? revision != intent.authorizationRevision()
                        : !SourceAuthorityChecks.nextRevision(intent.authorizationRevision(), revision))) {
            throw invalid("Inconsistent privilege receipt");
        }
        var recordedAt = MetaWireCodec.decodeInstant(outcome.getRecordedAt());
        if (!recordedAt.isBefore(MetaWireCodec.decodeInstant(request.getAbsoluteDeadline()))) {
            throw invalid("Privilege recording outside original deadline");
        }
        var row = new Outcome(revision, changed, recordedAt);
        return new Committed(Optional.of(row), receipt.getAppliedRevision());
    }

    private SourceAuthorityMutationRequest original(Intent intent, Instant deadline) {
        if (!certificate.equals(intent.owner().coordinatorCertificate())) {
            throw Status.PERMISSION_DENIED.asRuntimeException();
        }
        return intent.request(route, deadline);
    }

    private SourceMutationCall<Result> submission(Intent intent, Instant deadline) {
        var request = original(intent, deadline);
        return new SourceMutationCall<>(channel, request, row -> checked(request, intent, row),
                Rejected::new, new Unconfirmed());
    }

    public Result mutate(Intent intent, Instant deadline, MetaCallDeadline workflow) {
        return submission(intent, deadline).mutate(deadline, workflow);
    }

    public Result resolve(Intent intent, Instant deadline, Instant statusDeadline, MetaCallDeadline workflow) {
        return submission(intent, deadline).resolve(statusDeadline, workflow);
    }
}
