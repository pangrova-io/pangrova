package org.pangrova.planner.adaptivequery;

import org.pangrova.planner.api.adaptivequery.CoalesceResult;
import org.pangrova.planner.api.adaptivequery.PartitionGroup;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShufflePublication;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Verifies partition-aware coalescing over committed publication receipts. */
class PartitionCoalescerEvaluateTest {

    private static final long MB = 1024L * 1024;
    private static final String CHECKSUM = "00".repeat(32);
    private final PartitionCoalescer coalescer = new PartitionCoalescer();

    @Test
    void explicitEmptyPartitions_remainCovered() {
        var result = coalescer.evaluate(receipt(0, 0), 2,
                AdaptiveQueryConfig.ENABLED, Integer.MAX_VALUE);
        assertThat(result.groups()).containsExactly(new PartitionGroup(0, 2, 0));
    }

    @Test
    void singlePartition_belowMinPartitions_returnsNoOp() {
        assertThat(coalescer.evaluate(receipt(1024), 1, AdaptiveQueryConfig.ENABLED, Integer.MAX_VALUE))
                .isEqualTo(CoalesceResult.NO_OP);
    }

    @Test
    void smallPartitions_coalescedIntoFewerGroups() {
        long[] bytes = new long[8];
        java.util.Arrays.fill(bytes, 10 * MB);
        CoalesceResult result = coalescer.evaluate(receipt(bytes), 8,
                AdaptiveQueryConfig.ENABLED, Integer.MAX_VALUE);

        assertThat(result.isCoalesced()).isTrue();
        assertThat(result.originalCount()).isEqualTo(8);
        assertThat(result.coalescedCount()).isEqualTo(1);
        assertThat(result.groups()).hasSize(1);
        assertThat(result.groups().get(0).partitionCount()).isEqualTo(8);
    }

    @Test
    void largePartitions_noCoalescing() {
        assertThat(coalescer.evaluate(receipt(300 * MB, 300 * MB, 300 * MB, 300 * MB), 4,
                AdaptiveQueryConfig.ENABLED, Integer.MAX_VALUE)).isEqualTo(CoalesceResult.NO_OP);
    }

    @Test
    void mixedSizes_keepAdjacentOriginalPartitionRanges() {
        AdaptiveQueryConfig config = new AdaptiveQueryConfig(
                true, 100 * MB, 5.0, 256 * MB, 2, 10L * 1024 * 1024);
        CoalesceResult result = coalescer.evaluate(
                receipt(50 * MB, 10 * MB, 30 * MB, 20 * MB, 40 * MB), 5, config, Integer.MAX_VALUE);

        assertThat(result.isCoalesced()).isTrue();
        assertThat(result.originalCount()).isEqualTo(5);
        assertThat(result.groups()).containsExactly(
                new PartitionGroup(0, 3, 90 * MB), new PartitionGroup(3, 5, 60 * MB));
    }

    @Test
    void committedReceiptRejectsMissingPartition() {
        assertThatThrownBy(() -> new ShuffleCommitReceipt(
                new ShufflePublication("query", 1, 2, "shuffle"), 1, CHECKSUM,
                Map.of(0, new ShuffleCommitReceipt.Partition(0, 32, 1, CHECKSUM),
                        2, new ShuffleCommitReceipt.Partition(0, 64, 1, CHECKSUM))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Missing output partition");
    }

    @Test
    void committedReceiptsRequireExactCoverageAndBoundTheReadsPerConsumer() {
        var empty = new ShuffleCommitReceipt.Partition(-1, 0, 0, CHECKSUM);
        var full = new ShuffleCommitReceipt.Partition(0, 16, 1, CHECKSUM);
        var receipt = new ShuffleCommitReceipt(new ShufflePublication("query", 1, 2, "shuffle"),
                1, CHECKSUM, Map.of(0, full, 1, empty, 2, full, 3, full));

        assertThat(coalescer.evaluate(receipt, 5, AdaptiveQueryConfig.ENABLED, 2))
                .isEqualTo(CoalesceResult.NO_OP);
        assertThat(coalescer.evaluate(receipt, 4, AdaptiveQueryConfig.ENABLED, 1))
                .isEqualTo(CoalesceResult.NO_OP);
        assertThat(coalescer.evaluate(receipt, 4, AdaptiveQueryConfig.ENABLED, 2).groups()).containsExactly(
                new PartitionGroup(0, 2, 16), new PartitionGroup(2, 4, 32));
    }

    @Test
    void alignedJoinUsesCombinedBytesAndChecksEachInputsCoverage() {
        var config = new AdaptiveQueryConfig(true, 100, 5.0, 256, 2, 10L * 1024 * 1024);
        var left = receiptForStage(1, 45, 20, 30, 0);
        var right = receiptForStage(2, 15, 10, 20, 20);
        assertThat(coalescer.evaluateAligned(List.of(left, right), 4, config, 4).groups()).containsExactly(
                new PartitionGroup(0, 2, 90), new PartitionGroup(2, 4, 70));
        assertThat(coalescer.evaluateAligned(List.of(left, receiptForStage(2, 15, 10)), 4, config, 4))
                .isEqualTo(CoalesceResult.NO_OP);
        assertThat(coalescer.evaluateAligned(List.of(left, right), 4, config, 1))
                .isEqualTo(CoalesceResult.NO_OP);
    }

    @Test
    void combinedPartitionBytesSaturateWithoutCombiningAnOversizePartition() {
        var config = new AdaptiveQueryConfig(true, 100, 5.0, 256, 2, 10L * 1024 * 1024);
        var left = receiptForStage(1, Long.MAX_VALUE, 0, 1);
        var right = receiptForStage(2, 1, 0, 1);
        assertThat(coalescer.evaluateAligned(List.of(left, right), 3, config, 3).groups()).containsExactly(
                new PartitionGroup(0, 1, Long.MAX_VALUE), new PartitionGroup(1, 3, 2));
    }

    @Test
    void customMinPartitions_respected() {
        AdaptiveQueryConfig config = new AdaptiveQueryConfig(
                true, 256 * MB, 5.0, 256 * MB, 5, 10L * 1024 * 1024);
        assertThat(coalescer.evaluate(receipt(1 * MB, 1 * MB, 1 * MB), 3, config, Integer.MAX_VALUE))
                .isEqualTo(CoalesceResult.NO_OP);
    }

    private static ShuffleCommitReceipt receiptForStage(int stage, long... bytes) {
        return new ShuffleCommitReceipt(
                new ShufflePublication("query", stage, 2, "shuffle-" + stage),
                1, CHECKSUM, partitions(bytes));
    }

    private static ShuffleCommitReceipt receipt(long... bytes) {
        return new ShuffleCommitReceipt(
                new ShufflePublication("query", 1, 2, "shuffle"), 1, CHECKSUM, partitions(bytes));
    }

    private static Map<Integer, ShuffleCommitReceipt.Partition> partitions(long[] bytes) {
        Map<Integer, ShuffleCommitReceipt.Partition> partitions = new HashMap<>();
        for (int index = 0; index < bytes.length; index++) {
            long rows = bytes[index] == 0 ? 0 : 1;
            partitions.put(index, new ShuffleCommitReceipt.Partition(
                    rows - 1, bytes[index], rows, CHECKSUM));
        }
        return partitions;
    }
}
