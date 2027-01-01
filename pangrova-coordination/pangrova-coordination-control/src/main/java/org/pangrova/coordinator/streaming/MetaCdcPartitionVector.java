package org.pangrova.coordinator.streaming;

import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.protocol.meta.v1.StreamCommitProgress;
import org.pangrova.protocol.meta.v1.StreamEnrollment;
import org.pangrova.protocol.meta.v1.StreamInitialOffset;
import org.pangrova.streaming.api.checkpoint.CdcSourceCheckpoint;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.pangrova.streaming.api.source.CdcInitialPosition;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;

/** The original enrollment and committed next-offset vector from an observed Meta stream definition. */
public final class MetaCdcPartitionVector {

    private final Map<TopicPartitionOffset, StreamInitialOffset> originalRows;
    private final CdcSourceCheckpoint checkpoint;

    private MetaCdcPartitionVector(Map<TopicPartitionOffset, StreamInitialOffset> originalRows,
            CdcSourceCheckpoint checkpoint) {
        this.originalRows = Map.copyOf(originalRows);
        this.checkpoint = checkpoint;
    }

    /** Preserve discovery's original source check before decoding any retained partition positions. */
    public static MetaCdcPartitionVector forObservedSource(String provider, CdcSourceInventory inventory,
            Optional<StreamEnrollment> prior, Optional<StreamCommitProgress> progress) {
        if (!provider.equals(inventory.provider()) || prior.filter(row -> !provider.equals(row.getProvider())
                || !inventory.incarnation().equals(row.getIncarnation())).isPresent()) {
            throw new IllegalStateException("CDC physical source changed");
        }
        return from(prior, progress);
    }

    /**
     * Project persisted Meta data only. Initial positions survive a later commit; progress
     * replaces only the next offset for a partition already present in the enrollment.
     */
    public static MetaCdcPartitionVector from(Optional<StreamEnrollment> enrollment,
            Optional<StreamCommitProgress> progress) {
        if (progress.isPresent() && (enrollment.isEmpty() || progress.orElseThrow().getPointsCount() == 0)) {
            throw new IllegalStateException("Invalid CDC committed checkpoint");
        }
        var originalRows = new HashMap<TopicPartitionOffset, StreamInitialOffset>();
        var initial = new HashMap<TopicPartitionOffset, CdcInitialPosition>();
        var next = new HashMap<TopicPartitionOffset, Long>();
        enrollment.ifPresent(value -> value.getPartitionsList().forEach(row -> {
            var key = new TopicPartitionOffset(row.getTopic(), row.getPartition());
            if (originalRows.putIfAbsent(key, row) != null) {
                throw new IllegalStateException("Duplicate CDC initial partition");
            }
            initial.put(key, initialPosition(row));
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
        var source = enrollment.map(row -> new CdcSourceIncarnation(row.getProvider(), row.getIncarnation()));
        return new MetaCdcPartitionVector(originalRows, new CdcSourceCheckpoint(source, initial, next));
    }

    private static CdcInitialPosition initialPosition(StreamInitialOffset row) {
        var origin = switch (row.getOrigin()) {
            case 1 -> CdcInitialPositionOrigin.EARLIEST;
            case 2 -> CdcInitialPositionOrigin.LATEST;
            case 3 -> CdcInitialPositionOrigin.GROUP_COMMITTED;
            default -> throw new IllegalArgumentException("Invalid CDC initial source position");
        };
        return new CdcInitialPosition(origin, row.getBegin(), row.getEnd(), row.getNext());
    }

    /** Original transport rows are retained only for exact re-emission of an existing enrollment. */
    public Map<TopicPartitionOffset, StreamInitialOffset> originalRows() { return originalRows; }

    public CdcSourceCheckpoint checkpoint() { return checkpoint; }
}
