package org.pangrova.common.cdc;

import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/** Positive complete physical source observation, supplied only by a qualified provider. */
public record CdcSourceInventory(String provider, String incarnation, List<PartitionExtent> partitions) {
    private static final Comparator<PartitionExtent> ORDER = Comparator.comparing(PartitionExtent::topic)
            .thenComparingInt(PartitionExtent::partition);

    public CdcSourceInventory {
        if (provider == null || provider.isBlank() || incarnation == null || incarnation.isBlank()) {
            throw new IllegalArgumentException("CDC source inventory requires provider and exact incarnation");
        }
        partitions = List.copyOf(Objects.requireNonNull(partitions, "partitions").stream().sorted(ORDER).toList());
        if (partitions.isEmpty()) {
            throw new IllegalArgumentException("CDC source inventory must be complete and nonempty");
        }
        PartitionExtent previous = null;
        for (var extent : partitions) {
            if (previous != null && ORDER.compare(previous, extent) == 0) {
                throw new IllegalArgumentException("CDC source inventory contains a duplicate partition");
            }
            previous = extent;
        }
    }

    /** The exact observed provider identity, independently of the mutable partition extents. */
    public CdcSourceIncarnation physicalSource() {
        return new CdcSourceIncarnation(provider, incarnation);
    }

    /** Same physical source and complete partition membership; observed offset bounds may advance. */
    public boolean sameMembership(CdcSourceInventory other) {
        if (other == null || !provider.equals(other.provider) || !incarnation.equals(other.incarnation)
                || partitions.size() != other.partitions.size()) {
            return false;
        }
        for (int index = 0; index < partitions.size(); index++) {
            if (ORDER.compare(partitions.get(index), other.partitions.get(index)) != 0) {
                return false;
            }
        }
        return true;
    }

    /** Binary-search the canonical complete inventory for the exact admitted interval. */
    public boolean containsRange(String topic, int partition, long start, long end) {
        int index = Collections.binarySearch(partitions, new PartitionExtent(topic, partition, start, end), ORDER);
        return index >= 0 && partitions.get(index).contains(topic, partition, start, end);
    }

    public record PartitionExtent(String topic, int partition, long beginOffset, long endOffset) {
        public PartitionExtent {
            if (topic == null || topic.isBlank() || partition < 0 || beginOffset < 0 || endOffset < beginOffset) {
                throw new IllegalArgumentException("Invalid CDC source partition extent");
            }
        }

        public boolean contains(String targetTopic, int targetPartition, long start, long end) {
            return topic.equals(targetTopic) && partition == targetPartition
                    && beginOffset <= start && end <= endOffset;
        }
    }
}
