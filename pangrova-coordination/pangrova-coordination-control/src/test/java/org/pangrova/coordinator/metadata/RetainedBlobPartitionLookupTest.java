package org.pangrova.coordinator.metadata;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;

import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedBlobPartitionLookupTest {
    @Test
    void locatesTheExactBoundaryWithinTheRemainingManifestBudget() {
        var located = RetainedBlobPartitionLookup.locate(6, 9, budget(2), (after, limit) -> {
            if (after.isEmpty()) {
                assertThat(limit).isEqualTo(2);
                return page(2, 5, OptionalLong.of(2));
            }
            assertThat(after).hasValue(2);
            assertThat(limit).isOne();
            return page(4, 4, OptionalLong.empty());
        });
        assertThat(located.partition().id()).isEqualTo(4);
        assertThat(located.offset()).isOne();
    }

    @Test
    void cumulativeBudgetStopsBeforeTheNextWorkerRequest() {
        var calls = new AtomicInteger();
        assertThatThrownBy(() -> RetainedBlobPartitionLookup.locate(6, 9, budget(1), (after, limit) -> {
            assertThat(limit).isOne();
            calls.incrementAndGet();
            return page(2, 5, OptionalLong.of(2));
        })).isInstanceOf(ConnectorException.class);
        assertThat(calls.get()).isOne();
    }

    @ParameterizedTest
    @CsvSource({"1, 651", "256, 3"})
    void locatesALateRowAcrossSparseFragmentsWithoutTreatingTheCursorAsAnOrdinal(
            int sourcePageSize, int expectedRequests) {
        int fragmentCount = 700;
        int selected = 650;
        var fragments = IntStream.range(0, fragmentCount)
                .mapToObj(i -> new NativeDatasetScanPage.Partition(5L * i + 3, i % 3 + 1))
                .toList();
        long rows = fragments.stream().mapToLong(NativeDatasetScanPage.Partition::physicalRows).sum();
        long row = fragments.subList(0, selected).stream()
                .mapToLong(NativeDatasetScanPage.Partition::physicalRows).sum() + 1;
        var requests = new AtomicInteger();

        var located = RetainedBlobPartitionLookup.locate(row, rows, budget(fragmentCount), (after, limit) -> {
            requests.incrementAndGet();
            int start = after.isEmpty() ? 0 : Math.toIntExact((after.orElseThrow() - 3) / 5 + 1);
            int end = Math.min(start + Math.min(limit, sourcePageSize), fragmentCount);
            var next = end < fragmentCount ? OptionalLong.of(fragments.get(end - 1).id()) : OptionalLong.empty();
            return new NativeDatasetScanPage(1, new byte[32], new byte[32], new byte[]{1},
                    fragmentCount, fragments.subList(start, end), next);
        });

        assertThat(located.partition()).isEqualTo(fragments.get(selected));
        assertThat(located.offset()).isOne();
        assertThat(requests.get()).isEqualTo(expectedRequests);
    }

    @Test
    void rejectsAContinuationFromAnotherManifestEvenWhenItContainsTheTarget() {
        assertThatThrownBy(() -> RetainedBlobPartitionLookup.locate(6, 9, budget(2), (after, limit) ->
                after.isEmpty() ? page(2, 5, OptionalLong.of(2))
                        : new NativeDatasetScanPage(2, new byte[32], new byte[32], new byte[]{1}, 2,
                                List.of(new NativeDatasetScanPage.Partition(4, 4)), OptionalLong.empty())))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("manifest changed");
    }

    @Test
    void rejectsDuplicatePartitionAndInflatedRowsEvenWhenTheTargetWouldFit() {
        assertThatThrownBy(() -> RetainedBlobPartitionLookup.locate(6, 9, budget(2), (after, limit) ->
                after.isEmpty() ? page(2, 5, OptionalLong.of(2)) : page(2, 4, OptionalLong.empty())))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("ordered");
        assertThatThrownBy(() -> RetainedBlobPartitionLookup.locate(6, 9, budget(2), (after, limit) ->
                after.isEmpty() ? page(2, 5, OptionalLong.of(2)) : page(4, 5, OptionalLong.empty())))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("append-only");
    }

    @Test
    void rejectsEarlyTerminalPageBeforeSelectingItsFirstRow() {
        assertThatThrownBy(() -> RetainedBlobPartitionLookup.locate(0, 9, budget(2),
                (after, limit) -> page(2, 5, OptionalLong.empty())))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("omits");
    }

    private static SplitPlanningBudget budget(int partitions) {
        return new SplitPlanningBudget(System.nanoTime() + TimeUnit.SECONDS.toNanos(10), partitions);
    }

    private static NativeDatasetScanPage page(long id, long rows, OptionalLong next) {
        return new NativeDatasetScanPage(1, new byte[32], new byte[32], new byte[]{1}, 2,
                List.of(new NativeDatasetScanPage.Partition(id, rows)), next);
    }
}
