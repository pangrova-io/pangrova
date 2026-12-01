package org.pangrova.coordinator.streaming;

import org.pangrova.persistence.query.api.commit.CdcWriteCheckpoint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;

import java.util.HashMap;
import java.util.Map;

/** Reconstructs source acknowledgement only from an exact committed journal receipt. */
public final class CdcCheckpointRecovery {
    private CdcCheckpointRecovery() {}

    /** Return missing advances, without mutating saved offsets or widening the committed intervals. */
    public static Map<TopicPartitionOffset, Long> advance(CdcWriteCheckpoint checkpoint,
            StreamState stream, Map<TopicPartitionOffset, Long> savedOffsets) {
        var source = checkpoint.cdcSource();
        if (checkpoint.state() != WriteCommitState.COMMITTED
                || !source.streamId().equals(stream.streamName())
                || !source.sourceEpoch().equals(stream.checkpointId())
                || source.eventTimeEvidence().filter(evidence ->
                        !evidence.sourceFormat().equals(stream.sourceFormat())).isPresent()) {
            throw new IllegalStateException("CDC recovery requires the committed receipt for its stream checkpoint");
        }
        Map<TopicPartitionOffset, Long> recovered = new HashMap<>();
        for (var range : source.ranges()) {
            var partition = new TopicPartitionOffset(range.topic(), range.partition());
            long saved = recovered.getOrDefault(partition, savedOffsets.getOrDefault(partition, 0L));
            if (saved < range.startOffset()) {
                throw new IllegalStateException("CDC checkpoint has a gap before " + checkpoint.queryId());
            }
            if (saved < range.endOffset()) recovered.put(partition, range.endOffset());
        }
        return Map.copyOf(recovered);
    }
}
