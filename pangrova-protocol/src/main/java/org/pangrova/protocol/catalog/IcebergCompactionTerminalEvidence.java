package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Proposed terminal evidence of the existing maintenance run, derived from
 * an exact private SDK candidate. Only the original PostgreSQL run and
 * accepted-publication transaction may make this evidence durable.
 */
@Internal
public record IcebergCompactionTerminalEvidence(UUID runId, String fingerprint, String parentFingerprint,
        long snapshotId, long sequence, String membershipDigest, String versionAfter) {
    /** Require the complete proposed identity, not a guessed latest snapshot or an ordinary DML receipt. */
    public IcebergCompactionTerminalEvidence {
        Objects.requireNonNull(runId);
        if (!Sha256Digests.isSha256Hex(fingerprint) || !Sha256Digests.isSha256Hex(parentFingerprint)
                || fingerprint.equals(parentFingerprint) || snapshotId <= 0 || sequence <= 1
                || !Sha256Digests.isSha256Hex(membershipDigest)
                || versionAfter == null || versionAfter.isBlank() || versionAfter.length() > 1024) {
            throw new IllegalArgumentException("Invalid Iceberg compaction terminal evidence");
        }
    }

    /** Binds the exact SDK candidate to its original admitted parent and maintenance run. */
    public static IcebergCompactionTerminalEvidence fromCandidate(IcebergCompactionAdmission admission,
            IcebergCatalogPublication.Evidence candidate, String versionAfter) {
        Objects.requireNonNull(admission);
        Objects.requireNonNull(candidate);
        if (candidate.snapshotId() == admission.parent().snapshot()
                || candidate.sequence() != Math.addExact(admission.parent().sequence(), 1)
                || admission.run().versionBefore().equals(versionAfter)) {
            throw new IllegalArgumentException("Iceberg terminal evidence differs from the original candidate parent");
        }
        return new IcebergCompactionTerminalEvidence(admission.run().runId(), admission.plan().fingerprint(),
                admission.parent().plan().fingerprint(), candidate.snapshotId(), candidate.sequence(),
                candidate.membershipDigest(), versionAfter);
    }

    /** Existing run details must be extended with these facts, never replaced by a parallel logical receipt. */
    public Map<String, String> terminalDetails() {
        return Map.of("iceberg_compaction_fingerprint", fingerprint,
                "iceberg_compaction_parent", parentFingerprint,
                "iceberg_snapshot_id", Long.toString(snapshotId),
                "iceberg_sequence_number", Long.toString(sequence),
                "iceberg_membership_sha256", membershipDigest,
                "iceberg_version_after", versionAfter);
    }
}
