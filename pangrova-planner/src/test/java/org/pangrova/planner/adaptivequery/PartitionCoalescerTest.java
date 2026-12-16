package org.pangrova.planner.adaptivequery;

import org.pangrova.planner.api.adaptivequery.CoalesceResult;
import org.pangrova.planner.api.adaptivequery.PartitionGroup;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShufflePublication;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests partition coalescing over committed shuffle publication receipts. */
class PartitionCoalescerTest {

    private static final long MB = 1024L * 1024;
    private static final String CHECKSUM = "00".repeat(32);
    private final PartitionCoalescer coalescer = new PartitionCoalescer();

    @Test
    void singlePartition_belowMinPartitions_returnsNoOp() {
        var receipt = receipt(100 * MB);
        assertThat(coalescer.evaluate(receipt, 1, AdaptiveQueryConfig.ENABLED, Integer.MAX_VALUE))
                .isEqualTo(CoalesceResult.NO_OP);
    }

    @Test
    void allSmallPartitions_coalescedIntoFewerGroups() {
        long[] bytes = new long[10];
        java.util.Arrays.fill(bytes, 10 * MB);
        var result = coalescer.evaluate(receipt(bytes), bytes.length,
                AdaptiveQueryConfig.ENABLED, Integer.MAX_VALUE);

        assertThat(result.isCoalesced()).isTrue();
        assertThat(result.coalescedCount()).isLessThan(result.originalCount());
    }

    @Test
    void totalDataPreserved() {
        long[] bytes = {30 * MB, 20 * MB, 50 * MB, 10 * MB};
        var result = coalescer.evaluate(receipt(bytes), bytes.length,
                AdaptiveQueryConfig.ENABLED, Integer.MAX_VALUE);

        long originalTotal = 0;
        for (long value : bytes) {
            originalTotal += value;
        }
        long coalescedTotal = result.groups().stream().mapToLong(PartitionGroup::totalBytes).sum();
        assertThat(coalescedTotal).isEqualTo(originalTotal);
    }

    @Test
    void noGroupExceedsTargetSize() {
        var config = new AdaptiveQueryConfig(true, 128 * MB, 5.0, 256 * MB, 2, 10L * 1024 * 1024);
        long[] bytes = {60 * MB, 60 * MB, 60 * MB, 10 * MB};
        var result = coalescer.evaluate(receipt(bytes), bytes.length, config, Integer.MAX_VALUE);

        assertThat(result.isCoalesced()).isTrue();
        assertThat(result.groups()).allSatisfy(g ->
                assertThat(g.totalBytes()).isLessThanOrEqualTo(config.targetPartitionBytes()));
    }

    @Test
    void alreadyOptimalPartitions_returnsNoOp() {
        var config = new AdaptiveQueryConfig(true, 64 * MB, 5.0, 256 * MB, 2, 10L * 1024 * 1024);
        var result = coalescer.evaluate(receipt(64 * MB, 64 * MB), 2, config, Integer.MAX_VALUE);

        assertThat(result).isEqualTo(CoalesceResult.NO_OP);
    }

    @Test
    void ascendingSortOrder_smallPartitionsPackedFirst() {
        var config = new AdaptiveQueryConfig(true, 100 * MB, 5.0, 256 * MB, 2, 10L * 1024 * 1024);
        var result = coalescer.evaluate(receipt(10 * MB, 20 * MB, 30 * MB, 80 * MB), 4,
                config, Integer.MAX_VALUE);

        assertThat(result.isCoalesced()).isTrue();
        assertThat(result.coalescedCount()).isEqualTo(2);
    }

    private static ShuffleCommitReceipt receipt(long... bytes) {
        Map<Integer, ShuffleCommitReceipt.Partition> partitions = new HashMap<>();
        for (int index = 0; index < bytes.length; index++) {
            long rows = bytes[index] == 0 ? 0 : 1;
            partitions.put(index, new ShuffleCommitReceipt.Partition(
                    rows - 1, bytes[index], rows, CHECKSUM));
        }
        return new ShuffleCommitReceipt(
                new ShufflePublication("query", 1, 2, "shuffle"), 1, CHECKSUM, partitions);
    }
}
