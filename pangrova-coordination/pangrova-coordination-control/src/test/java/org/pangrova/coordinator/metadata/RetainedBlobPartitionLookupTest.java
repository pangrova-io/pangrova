package org.pangrova.coordinator.metadata;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;

import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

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

    private static SplitPlanningBudget budget(int partitions) {
        return new SplitPlanningBudget(System.nanoTime() + TimeUnit.SECONDS.toNanos(10), partitions);
    }

    private static NativeDatasetScanPage page(long id, long rows, OptionalLong next) {
        return new NativeDatasetScanPage(1, new byte[32], new byte[32], new byte[]{1}, 2,
                List.of(new NativeDatasetScanPage.Partition(id, rows)), next);
    }
}
