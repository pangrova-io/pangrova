package org.pangrova.coordinator.indexing;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class IndexSkipRatioAccumulatorTest {

    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");

    @Test
    void ratioIsZeroUntilEnoughSplitsAreObserved() {
        var accumulator = new IndexSkipRatioAccumulator();
        accumulator.record("tenant-a", TABLE, List.of("value"), 31, 31);
        assertThat(accumulator.skipRatio("tenant-a", TABLE, "value")).isZero();

        accumulator.record("tenant-a", TABLE, List.of("value"), 1, 0);
        assertThat(accumulator.skipRatio("tenant-a", TABLE, "value")).isEqualTo(1.0 / 32);
    }

    @Test
    void ratioIsTheObservedSkippedShare() {
        var accumulator = new IndexSkipRatioAccumulator();
        accumulator.record("tenant-a", TABLE, List.of("value"), 100, 40);
        assertThat(accumulator.skipRatio("tenant-a", TABLE, "value")).isEqualTo(0.6);
    }

    @Test
    void observationsStayIsolatedPerTenantTableAndColumn() {
        var accumulator = new IndexSkipRatioAccumulator();
        accumulator.record("tenant-a", TABLE, List.of("value"), 100, 25);

        assertThat(accumulator.skipRatio("tenant-b", TABLE, "value")).isZero();
        assertThat(accumulator.skipRatio("tenant-a", new QualifiedTableName("cat", "db", "other"),
                "value")).isZero();
        assertThat(accumulator.skipRatio("tenant-a", TABLE, "other")).isZero();
    }

    @Test
    void everyPredicateColumnOfOneScanIsRecorded() {
        var accumulator = new IndexSkipRatioAccumulator();
        accumulator.record("tenant-a", TABLE, List.of("value", "region"), 64, 16);

        assertThat(accumulator.skipRatio("tenant-a", TABLE, "value")).isEqualTo(0.75);
        assertThat(accumulator.skipRatio("tenant-a", TABLE, "region")).isEqualTo(0.75);
    }

    @Test
    void boundedEntriesDropNewKeysAndCountThem() {
        var accumulator = new IndexSkipRatioAccumulator();
        for (int index = 0; index < IndexSkipRatioAccumulator.MAX_ENTRIES; index++) {
            accumulator.record("tenant-a", new QualifiedTableName("cat", "db", "t" + index),
                    List.of("value"), 64, 32);
        }
        assertThat(accumulator.droppedObservations()).isZero();

        accumulator.record("tenant-a", new QualifiedTableName("cat", "db", "overflow"),
                List.of("value"), 64, 0);
        assertThat(accumulator.droppedObservations()).isOne();
        assertThat(accumulator.skipRatio("tenant-a",
                new QualifiedTableName("cat", "db", "overflow"), "value")).isZero();
        assertThat(accumulator.skipRatio("tenant-a",
                new QualifiedTableName("cat", "db", "t0"), "value")).isEqualTo(0.5);
    }

    @Test
    void unknownTenantAndEmptyObservationsAreIgnored() {
        var accumulator = new IndexSkipRatioAccumulator();
        accumulator.record(null, TABLE, List.of("value"), 64, 0);
        accumulator.record("tenant-a", TABLE, List.of(), 64, 0);
        accumulator.record("tenant-a", TABLE, List.of("value"), 0, 0);

        assertThat(accumulator.skipRatio(null, TABLE, "value")).isZero();
        assertThat(accumulator.skipRatio("tenant-a", TABLE, "value")).isZero();
        assertThat(accumulator.droppedObservations()).isZero();
    }
}
