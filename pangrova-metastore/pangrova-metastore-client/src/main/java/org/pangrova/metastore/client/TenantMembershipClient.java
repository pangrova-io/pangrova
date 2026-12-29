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

import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Single-shot membership DDL and read-only resolution of the identical original request. */
@Internal
public final class TenantMembershipClient {
    private static final int MAX_NAME_UNITS = 255;
    private static final int MAX_ACTOR_UNITS = 512;
    private static final int MAX_NAME_BYTES = 3 * MAX_NAME_UNITS;
    private static final int MAX_ACTOR_BYTES = 3 * MAX_ACTOR_UNITS;
    private static final byte[] STATEMENT = ascii("PANGROVA-META-ORIGINAL-TENANT-MEMBERSHIP-DDL-V17\0");
    private static final byte[] OPERATION = ascii("PANGROVA-META-ORIGINAL-TENANT-MEMBERSHIP-OP-V17\0");
    private final Channel channel;
    private final ReadRoute route;
    private final String certificate;

    TenantMembershipClient(Channel channel, MetaRoute route, String certificate) {
        this.channel = Objects.requireNonNull(channel);
        this.route = MetaWireCodec.encodeRoute(route);
        this.certificate = certificate;
        digestBytes(certificate);
        if (!this.route.getScopeId().equals(ByteString.copyFromUtf8("system/security-source-publication/v1"))) {
            throw new IllegalArgumentException("Expected the security source route");
        }
    }

    public enum Action { GRANT, REVOKE }

    public record Intent(SourceCatalogIntentCodec.DdlOwner owner, String acceptanceSha256, String tenant,
            String actor, long authorizationRevision, String principal, Action action) {
        public Intent {
            Objects.requireNonNull(owner);
            digestBytes(acceptanceSha256);
            Objects.requireNonNull(action);
            if (authorizationRevision <= 0 || tenant.isBlank() || tenant.length() > MAX_NAME_UNITS
                    || actor.isBlank() || actor.length() > MAX_ACTOR_UNITS
                    || principal.isBlank() || principal.length() > MAX_NAME_UNITS) {
                throw new IllegalArgumentException("Invalid tenant membership identity");
            }
        }

        private byte[] body() {
            return encode(out -> {
                SourceCatalogIntentCodec.writeOwner(out, owner);
                out.write(digestBytes(acceptanceSha256));
                text(out, tenant, MAX_NAME_BYTES);
                text(out, actor, MAX_ACTOR_BYTES);
                out.writeLong(authorizationRevision);
                text(out, principal, MAX_NAME_BYTES);
                out.writeByte(action == Action.GRANT ? 1 : 2);
            });
        }

        public String statementSha256() {
            return HexFormat.of().formatHex(hash(STATEMENT, body()));
        }

        SourceAuthorityMutationRequest request(ReadRoute route, Instant deadline) {
            var operation = ByteString.copyFrom(hash(OPERATION,
                    encode(out -> text(out, owner.anchor().executionId(), 128))));
            var encoded = SourcePublicationIntentCodec.command(
                    SourceIntentKind.SOURCE_INTENT_KIND_TENANT_MEMBERSHIP_VALUE, operation, body(), deadline);
            return SourceAuthorityChecks.original(route, operation, encoded.intentSha256(), deadline)
                    .setTenantMembership(encoded.envelope()).build();
        }
    }

    public sealed interface Result permits Committed, Rejected, Unconfirmed {}

    public record Committed(boolean changed, long authorizationRevision, long appliedRevision) implements Result {}

    public record Rejected(Reason reason) implements Result {}

    public record Unconfirmed() implements Result {}

    static Committed checked(SourceAuthorityMutationRequest request, Intent intent,
            SourceAuthorityMutationReceipt receipt) {
        SourceAuthorityChecks.requireReceipt(request, receipt);
        var outcome = receipt.getTenantMembership();
        if (!outcome.hasChanged() || !outcome.hasAuthorizationRevision() || outcome.getAuthorizationRevision() <= 0
                || (outcome.getChanged()
                        ? !SourceAuthorityChecks.nextRevision(intent.authorizationRevision(),
                                outcome.getAuthorizationRevision())
                        : outcome.getAuthorizationRevision() != intent.authorizationRevision())) {
            throw invalid("Inconsistent tenant membership receipt");
        }
        return new Committed(outcome.getChanged(), outcome.getAuthorizationRevision(), receipt.getAppliedRevision());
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
