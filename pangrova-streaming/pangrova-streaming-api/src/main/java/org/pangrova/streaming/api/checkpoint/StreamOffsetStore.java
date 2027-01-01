package org.pangrova.streaming.api.checkpoint;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.watermark.CdcWatermarkSnapshot;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Original durable next-offset authority for journaled CDC. */
@Internal
public interface StreamOffsetStore {
    /**
     * Acknowledge only the exact committed receipt under the current checkpoint owner.
     * Return the full durable offset vector, including progress already acknowledged by a peer.
     * Watermark progress and advancing offsets belong to the same original transaction.
     */
    Map<TopicPartitionOffset, Long> acknowledgeCommitted(StreamState expected, String commitFingerprint);

    /**
     * Freeze the exact observed physical source and complete initial next-offset vector.
     * An unknown historical checkpoint with progress cannot be reassociated.
     */
    Map<TopicPartitionOffset, Long> freezeObservedPositions(StreamState expected,
            CdcSourceInventory inventory, Map<TopicPartitionOffset, CdcInitialPosition> observed);

    /** Independently qualified original-source enrollment; never an implicit default. */
    void enrollWatermarkPolicy(StreamState expected, CdcWatermarkPolicy policy);

    /** An absent or blocked policy cannot qualify the current watermark. */
    Optional<CdcWatermarkPolicy> watermarkEnrollment(StreamState stream);

    /** Exact original checkpoint status, including historical frontier separately from eligibility. */
    Optional<CdcWatermarkSnapshot> watermarkSnapshot(StreamState stream);

    /** Advisory publication order only; the current owner is checked and keys do not grant offset authority. */
    List<TopicPartitionOffset> partitionAdvanceOrder(StreamState expected);

    /** Read-only original namespace lookup of durable next offsets; never advances the checkpoint. */
    Map<TopicPartitionOffset, Long> loadOffsets(String streamName);
}
