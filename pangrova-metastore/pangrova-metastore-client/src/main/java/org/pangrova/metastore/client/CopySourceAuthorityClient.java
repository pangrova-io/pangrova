package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Applied;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Found;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.ReadResult;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Refused;
import org.pangrova.metastore.client.FileRegistryAuthorityClient.Rejected;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadFileRegistryRequest;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceIntentKind;

import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

import static org.pangrova.metastore.client.SourceAuthorityChecks.invalid;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.ascii;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.digestBytes;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.encode;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.hash;
import static org.pangrova.metastore.client.SourceCatalogIntentCodec.text;

/** Exact COPY task authority. Bearers stay outside the metadata transport and storage. */
@Internal
public final class CopySourceAuthorityClient {
    private static final int TEXT = 1024;
    private static final int URI = 4096;
    private static final int DIGEST = 32;
    private static final int UUID_BYTES = 16;
    private static final String ERROR = "Invalid COPY source admission";
    private static final byte[] RECOVERY = ascii("PANGROVA-COPY-RECOVERY-V17\0");
    private static final byte[] DOMAIN = ascii("PANGROVA-STAGE-IMPORT-V17\0");
    private final FileRegistryAuthorityClient registry;
    private final ReadRoute route;

    CopySourceAuthorityClient(FileRegistryAuthorityClient registry, ReadRoute route) {
        this.registry = registry;
        this.route = route;
    }

    public record Attempt(ExecutionAnchor owner, String tenant, String principal, String attemptId, long epoch,
                          long deadlineMillis, String nonceSha256) {}

    public record Target(String profile, UUID incarnation, long revision, String source, String managedRoot,
                         String backendSha256) {
        private void write(DataOutputStream out) throws IOException {
            text(out, profile, TEXT);
            out.writeLong(incarnation.getMostSignificantBits());
            out.writeLong(incarnation.getLeastSignificantBits());
            out.writeLong(revision);
            text(out, source, URI);
            text(out, managedRoot, URI);
            out.write(digestBytes(backendSha256));
        }
    }

    public record Proof(String sourceVersion, String contentSha256, long size) {}
    public record Observation(Target target, Optional<Proof> proof) {}

    public sealed interface Action permits Issue, Frozen, Redeem, Record {}
    public record Issue(Target target) implements Action {}
    public record Frozen(String parent) implements Action {}
    public record Redeem(Target target) implements Action {}
    public record Record(Target target, Proof proof) implements Action {}

    private static void owner(DataOutputStream out, SourceCoordinatorActor actor, ExecutionAnchor owner,
            String tenant, String principal, String task, long epoch, long deadline) throws IOException {
        SourceCatalogIntentCodec.writeOwner(out, owner.executionId(), owner.ownerId(), owner.ownerIncarnation(),
                owner.fencingToken(), HexFormat.of().formatHex(actor.certificateSha256()), actor.enrollmentRevision());
        text(out, tenant, TEXT);
        text(out, principal, TEXT);
        text(out, task, TEXT);
        out.writeLong(epoch);
        out.writeLong(deadline);
    }

    private static byte[] body(SourceCoordinatorActor actor, Attempt a, Action action) {
        var owner = a.owner();
        if (!actor.coordinatorId().equals(owner.ownerId())
                || !actor.coordinatorIncarnation().equals(owner.ownerIncarnation())) throw invalid(ERROR);
        return encode(out -> {
            actor.write(out);
            out.writeLong(-1);
            out.writeShort(1);
            owner(out, actor, owner, a.tenant(), a.principal(), a.attemptId(), a.epoch(), a.deadlineMillis());
            out.write(digestBytes(a.nonceSha256()));
            if (action instanceof Issue issue) {
                out.writeByte(1);
                issue.target().write(out);
            } else if (action instanceof Frozen frozen) {
                out.writeByte(2);
                text(out, frozen.parent(), TEXT);
            } else if (action instanceof Redeem redeem) {
                out.writeByte(3);
                redeem.target().write(out);
            } else if (action instanceof Record record) {
                out.writeByte(4);
                record.target().write(out);
                text(out, record.proof().sourceVersion(), TEXT);
                out.write(digestBytes(record.proof().contentSha256()));
                out.writeLong(record.proof().size());
            } else throw invalid(ERROR);
        });
    }

    public ReadResult<Observation> apply(SourceCoordinatorActor actor, Attempt a, Action action,
            Instant deadline, MetaCallDeadline workflow) {
        byte[] body = body(actor, a, action);
        var digest = ByteString.copyFrom(hash(DOMAIN, body));
        var command = SourcePublicationIntentCodec.command(SourceIntentKind.SOURCE_INTENT_KIND_STAGE_IMPORT_VALUE,
                SourceFileRegistryIntentCodec.newOperationId(), body, deadline);
        var request = SourceAuthorityChecks.original(route, command.operationId(), command.intentSha256(), deadline)
                .setStageImport(command.envelope()).build();
        var result = registry.<Long>mutate(request, workflow, receipt -> {
            if (!receipt.getStageImportSha256().equals(digest)) throw invalid(ERROR);
            return new Applied<>(receipt.getAppliedRevision(), true);
        });
        if (result instanceof Refused<Long> refused) return new Rejected<>(refused.reason());
        return observe(body, false, a.deadlineMillis(), digest, ((Applied<Long>) result).value(), action,
                deadline, workflow);
    }

    /** Look up a sealed original under a strictly newer recovery fence. No ticket is issued. */
    public ReadResult<Observation> recover(SourceCoordinatorActor actor, ExecutionAnchor owner, String tenant,
            String principal, String sourceAttempt, long epoch, Instant deadline, MetaCallDeadline workflow) {
        if (!actor.coordinatorId().equals(owner.ownerId())
                || !actor.coordinatorIncarnation().equals(owner.ownerIncarnation())) throw invalid(ERROR);
        byte[] body = encode(out -> owner(out, actor, owner, tenant, principal, sourceAttempt,
                epoch, deadline.toEpochMilli()));
        return observe(body, true, deadline.toEpochMilli(), ByteString.copyFrom(hash(RECOVERY, body)), 1,
                null, deadline, workflow);
    }

    private ReadResult<Observation> observe(byte[] body, boolean recovery, long expiryMillis, ByteString digest,
            long applied, Action action, Instant deadline, MetaCallDeadline workflow) {
        var query = ByteString.copyFrom(new byte[] {(byte) (recovery ? 2 : 1)}).concat(ByteString.copyFrom(body));
        var select = ReadFileRegistryRequest.newBuilder().setRoute(route).setCopySource(query)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline)).build();
        var response = registry.read(select, deadline, workflow);
        if (response.hasUnavailable()) {
            return new Rejected<>(SourceAuthorityChecks.requireReason(response.getUnavailable()));
        }
        var row = response.getCopySource();
        registry.requireCut(row.getCut(), deadline);
        if (!row.getRequestSha256().equals(digest) || row.getProfileIncarnation().size() != UUID_BYTES
                || row.getBackendSha256().size() != DIGEST || row.getProfileRevision() <= 0
                || row.getCut().getApplied().getIndex() < applied
                || row.hasSize() != row.hasSourceVersion() || row.getContentSha256().size() != (row.hasSize() ? DIGEST : 0)
                || !row.hasExpiresAt()) throw invalid(ERROR);
        var expiry = MetaWireCodec.decodeInstant(row.getExpiresAt());
        if (!Instant.now().isBefore(expiry) || expiry.isAfter(Instant.ofEpochMilli(expiryMillis))) {
            throw invalid(ERROR);
        }
        workflow.limit(expiry);
        var uuid = row.getProfileIncarnation().asReadOnlyByteBuffer();
        var target = new Target(row.getProfile(), new UUID(uuid.getLong(), uuid.getLong()), row.getProfileRevision(),
                row.getSourceUrl(), row.getManagedRoot(), HexFormat.of().formatHex(row.getBackendSha256().toByteArray()));
        var proof = row.hasSize() ? Optional.of(new Proof(row.getSourceVersion(),
                HexFormat.of().formatHex(row.getContentSha256().toByteArray()), row.getSize())) : Optional.<Proof>empty();
        if ((recovery || action instanceof Frozen) && proof.isEmpty()
                || action instanceof Issue issue && !target.equals(issue.target())
                || action instanceof Redeem redeem && !target.equals(redeem.target())
                || action instanceof Record record && (!target.equals(record.target())
                    || !proof.equals(Optional.of(record.proof())))) throw invalid(ERROR);
        return new Found<>(new Observation(target, proof));
    }
}
