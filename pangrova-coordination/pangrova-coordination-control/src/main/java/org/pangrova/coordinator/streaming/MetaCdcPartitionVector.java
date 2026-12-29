package org.pangrova.coordinator.streaming;

import org.pangrova.protocol.meta.v1.StreamCommitProgress;
import org.pangrova.protocol.meta.v1.StreamEnrollment;
import org.pangrova.protocol.meta.v1.StreamInitialOffset;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;

/** The original enrollment and committed next-offset vector from an observed Meta stream definition. */
public final class MetaCdcPartitionVector {

    private final Map<TopicPartitionOffset, StreamInitialOffset> initialOffsets;
    private final Map<TopicPartitionOffset, Long> nextOffsets;

    private MetaCdcPartitionVector(Map<TopicPartitionOffset, StreamInitialOffset> initialOffsets,
            Map<TopicPartitionOffset, Long> nextOffsets) {
        this.initialOffsets = Map.copyOf(initialOffsets);
        this.nextOffsets = Map.copyOf(nextOffsets);
    }

    /**
     * Project persisted Meta data only. Initial positions survive a later commit; progress
     * replaces only the next offset for a partition already present in the enrollment.
     */
    public static MetaCdcPartitionVector from(Optional<StreamEnrollment> enrollment,
            Optional<StreamCommitProgress> progress) {
        var initial = new HashMap<TopicPartitionOffset, StreamInitialOffset>();
        var next = new HashMap<TopicPartitionOffset, Long>();
        enrollment.ifPresent(value -> value.getPartitionsList().forEach(row -> {
            var key = new TopicPartitionOffset(row.getTopic(), row.getPartition());
            if (initial.putIfAbsent(key, row) != null) {
                throw new IllegalStateException("Duplicate CDC initial partition");
            }
            next.put(key, row.getNext());
        }));
        var committed = new HashSet<TopicPartitionOffset>();
        progress.ifPresent(value -> value.getPointsList().forEach(point -> {
            var key = new TopicPartitionOffset(point.getTopic(), point.getPartition());
            var original = next.replace(key, point.getNext());
            if (!committed.add(key) || original == null || original > point.getNext()) {
                throw new IllegalStateException("Invalid CDC committed checkpoint");
            }
        }));
        return new MetaCdcPartitionVector(initial, next);
    }

    public Map<TopicPartitionOffset, StreamInitialOffset> initialOffsets() { return initialOffsets; }

    public Map<TopicPartitionOffset, Long> nextOffsets() { return nextOffsets; }
}
