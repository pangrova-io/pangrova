package org.pangrova.protocol.catalog;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Objects;

/**
 * Catalog-domain projection of an already canonical Worker compaction request.
 * The task codec owns decoding and validation; the catalog persistence owner
 * independently compares the original issuance bytes and checks its live lease.
 * No generated task or execution transport type crosses that persistence port.
 */
@Internal
public final class PaimonCompactionStageRequest {
    private final CompactionStageRequest request;

    private PaimonCompactionStageRequest(CompactionStageRequest request) {
        this.request = request;
    }

    /** Validates the complete live task envelope before projecting its immutable catalog identity. */
    public static PaimonCompactionStageRequest admitted(TaskRequest request) {
        return new PaimonCompactionStageRequest(CompactionStageRequest.admitted(request));
    }

    public SourceTableKey key() { return request.key(); }
    public String principal() { return request.principal(); }
    public CompactionStage.Attempt attempt() { return request.attempt(); }
    public String attemptSha256() { return request.attemptSha256(); }
    public long pageOrdinal() { return request.pageOrdinal(); }
    public long deadlineEpochMs() { return request.deadlineEpochMs(); }

    /** Equality with the exact durable bytes, not a reconstructed or current task. */
    public boolean matchesCanonicalBytes(byte[] retained) { return request.matchesCanonicalBytes(retained); }

    /** Rechecks the user's exact original admitted source and deployed catalog before any physical stage access. */
    public void requireOriginal(PaimonCompactionAuthority.Recorded recorded, SourceCatalogDeployment expected) {
        Objects.requireNonNull(recorded);
        var owner = recorded.admission();
        var root = owner.publication().root();
        var plan = attempt().plan();
        request.requireDeployment(owner.declaration());
        if (!plan.run().equals(owner.run())
                || !plan.source().equals(PaimonCompactionAuthority.version(owner.publication()))
                || !plan.table().format().equals("PAIMON")
                || !plan.table().formatTableUuid().equals(root.tableUuid().toString())
                || !plan.table().location().equals(root.scope().tableRoot())
                || !plan.table().schemaFingerprint().equals(root.schemaFingerprint())
                || !"paimon".equals(owner.declaration().provider())
                || !request.deployment().equals(expected)
                || !key().equals(owner.key())
                || !principal().equals(owner.principal())) {
            throw new IllegalArgumentException("Paimon stage request differs from the original retained admission");
        }
    }

    /** Historical identity only. It cannot supply live admission, a lease, or proof of drain. */
    public record RetainedAttempt(CompactionStage.Attempt attempt, long pageOrdinal) {}

    /**
     * Decodes the original retained request's work identity for independently settled
     * historical evidence. No live task admission is inferred from these bytes.
     */
    public static RetainedAttempt retainedAttempt(byte[] canonicalRequest) {
        try {
            var work = CompactionStageCodec.decodeTask(TaskRequest.parseFrom(canonicalRequest));
            return new RetainedAttempt(work.attempt(), work.pageOrdinal());
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Invalid retained original Paimon Worker request", malformed);
        }
    }
}
