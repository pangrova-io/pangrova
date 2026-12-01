package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectReclaimEvidence;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

/** Joined observations for one original typed cleanup batch, not a new retirement grant. */
@Experimental
public record SourceCleanupAbsenceProof(String exactReceiptSha256, List<ExactObjectReclaimEvidence> observations) {
    public SourceCleanupAbsenceProof {
        observations = List.copyOf(observations);
        if (!Sha256Digests.isSha256Hex(exactReceiptSha256) || observations.isEmpty()
                || observations.size() > SourceCleanupBatch.MAX_EXACT_OBJECTS) {
            throw new IllegalArgumentException("Invalid exact source absence proof");
        }
    }

    public static SourceCleanupAbsenceProof of(SourceCleanupBatch batch,
            List<ExactObjectReclaimEvidence> observations) {
        var proof = new SourceCleanupAbsenceProof(batch.exactReceiptSha256(), observations);
        proof.requireMatches(batch);
        return proof;
    }

    /** Every observation must identify the exact original ordered retired revision and checksum. */
    public void requireMatches(SourceCleanupBatch batch) {
        if (!Sha256Digests.equalSha256(exactReceiptSha256, batch.exactReceiptSha256())
                || observations.size() != batch.exactRevisions().size()
                || observations.size() != batch.objects().size()) {
            throw new IllegalArgumentException("Source absence proof differs from the original typed deletion set");
        }
        for (int index = 0; index < observations.size(); index++) {
            var observation = observations.get(index);
            if (!observation.revision().equals(batch.exactRevisions().get(index))
                    || !Sha256Digests.equalSha256(observation.checksumSha256(),
                            batch.objects().get(index).winnerChecksumSha256())) {
                throw new IllegalArgumentException("Source absence proof substitutes a retired revision or bytes");
            }
        }
    }

    /** Hash the original ordered revision/byte receipt and each exact provider observation. */
    public String sha256() {
        var digest = Sha256Digests.sha256();
        digest.update("pangrova-managed-source-absence-v1".getBytes(StandardCharsets.UTF_8));
        digest.update(HexFormat.of().parseHex(exactReceiptSha256));
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(observations.size()).array());
        for (var observation : observations) {
            digest.update(observation.observation().name().getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
            digest.update(observation.absenceReason().name().getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
        }
        return HexFormat.of().formatHex(digest.digest());
    }
}
