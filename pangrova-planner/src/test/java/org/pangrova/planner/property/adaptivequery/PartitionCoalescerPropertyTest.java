package org.pangrova.planner.property.adaptivequery;

import org.pangrova.planner.adaptivequery.AdaptiveQueryConfig;
import org.pangrova.planner.adaptivequery.PartitionCoalescer;
import org.pangrova.planner.api.adaptivequery.CoalesceResult;
import org.pangrova.planner.api.adaptivequery.PartitionGroup;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShufflePublication;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.LongRange;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Property-based tests for coalescing over committed partition receipts. */
class PartitionCoalescerPropertyTest {

    private static final String CHECKSUM = "00".repeat(32);
    private final PartitionCoalescer coalescer = new PartitionCoalescer();

    @Property(tries = 10)
    void allPartitionsAccountedFor(
            @ForAll @IntRange(min = 2, max = 50) int numPartitions,
            @ForAll @LongRange(min = 1, max = 500_000_000) long maxPartitionBytes) {
        var receipt = receipt(numPartitions, maxPartitionBytes);
        CoalesceResult result = coalescer.evaluate(
                receipt, numPartitions, AdaptiveQueryConfig.ENABLED, Integer.MAX_VALUE);
        if (result == CoalesceResult.NO_OP) {
            return;
        }
        Set<Integer> allIds = new HashSet<>();
        for (PartitionGroup group : result.groups()) {
            for (int id = group.startInclusive(); id < group.endExclusive(); id++) {
                assertThat(allIds.add(id))
                        .as("Partition %d appears in multiple groups", id)
                        .isTrue();
            }
        }
        assertThat(allIds).hasSize(receipt.partitions().size());
    }

    @Property(tries = 10)
    void groupsRespectTargetSize(
            @ForAll @IntRange(min = 2, max = 50) int numPartitions,
            @ForAll @LongRange(min = 1, max = 500_000_000) long maxPartitionBytes) {
        long targetBytes = AdaptiveQueryConfig.ENABLED.targetPartitionBytes();
        CoalesceResult result = coalescer.evaluate(
                receipt(numPartitions, maxPartitionBytes), numPartitions,
                AdaptiveQueryConfig.ENABLED, Integer.MAX_VALUE);
        if (result == CoalesceResult.NO_OP) {
            return;
        }
        for (PartitionGroup group : result.groups()) {
            if (group.partitionCount() > 1) {
                assertThat(group.totalBytes())
                        .as("Multi-partition group exceeds target")
                        .isLessThanOrEqualTo(targetBytes);
            }
        }
    }

    @Property(tries = 10)
    void coalescedCountNeverExceedsOriginal(
            @ForAll @IntRange(min = 2, max = 50) int numPartitions,
            @ForAll @LongRange(min = 1, max = 500_000_000) long maxPartitionBytes) {
        CoalesceResult result = coalescer.evaluate(
                receipt(numPartitions, maxPartitionBytes), numPartitions,
                AdaptiveQueryConfig.ENABLED, Integer.MAX_VALUE);
        if (result != CoalesceResult.NO_OP) {
            assertThat(result.coalescedCount()).isLessThan(result.originalCount());
        }
    }

    private static ShuffleCommitReceipt receipt(int count, long maxBytes) {
        Map<Integer, ShuffleCommitReceipt.Partition> partitions = new HashMap<>();
        for (int index = 0; index < count; index++) {
            long bytes = 1 + (maxBytes * (index + 1)) / count;
            partitions.put(index, new ShuffleCommitReceipt.Partition(0, bytes, 1, CHECKSUM));
        }
        return new ShuffleCommitReceipt(
                new ShufflePublication("query", 1, 2, "shuffle-prop"), 1, CHECKSUM, partitions);
    }
}
