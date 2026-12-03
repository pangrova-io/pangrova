package org.pangrova.indexing.pruning;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.index.statistics.FileColumnStatistics;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.indexing.api.pruning.JoinPruningSummary;
import org.pangrova.indexing.api.pruning.TopKBoundary;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class SplitColumnRangeTest {
    record Split(List<String> dataFilePaths, boolean independent) implements ConnectorSplit {
        @Override public Map<String, String> splitProperties() { return Map.of(); }
        @Override public List<String> indexPruningFilePaths() { return independent ? dataFilePaths : List.of(); }
    }

    @Test
    void primaryFileMissCannotRemoveMatchingSiblingOrUnknownMergeUnit() {
        var low = stat("a", "b");
        var high = stat("x", "z");
        var stats = Map.of("low", List.of(low), "high", List.of(high));
        var group = new Split(List.of("low", "high"), true);
        var missing = new Split(List.of("low", "unknown"), true);
        var merged = new Split(List.of("low"), false);
        var safe = new Split(List.of("low"), true);
        var only = List.<ConnectorSplit>of(group, missing, merged, safe);
        var top = new TopKSplitPruner();
        assertThat(top.applyBoundary(only, stats, new TopKBoundary("v", "w", true, 1)))
                .containsExactly(group, missing, merged);
        assertThat(new JoinSplitPruner().applyBuildSideSummary(only, stats,
                new JoinPruningSummary("v", "y", "z", 1))).containsExactly(group, missing, merged);
        assertThat(top.orderByStatistics(only, stats, "v", true)).containsExactly(group, safe, missing, merged);
        assertThat(top.applyBoundary(only, stats, new TopKBoundary("v", 5L, true, 1))).containsExactlyElementsOf(only);
    }

    @Test
    void typedEnvelopeIsAbsentOnIncompleteOrIncompatibleBounds() {
        var one = new Split(List.of("a"), true);
        assertThat(SplitColumnRange.complete(one, Map.of("a", List.of(stat(7L, 3L))), "v")).isNull();
        assertThat(SplitColumnRange.complete(one, Map.of("a", List.of(stat(7L, "z"))), "v")).isNull();
        assertThat(SplitColumnRange.complete(one, Map.of("a", List.of(stat(0.0, Double.NaN))), "v")).isNull();
        assertThat(SplitColumnRange.complete(one, Map.of("a", List.of(stat(1L, 3L), stat(5L, 9L))), "v")).isNull();
    }

    private static FileColumnStatistics stat(Comparable<?> lo, Comparable<?> hi) {
        return new FileColumnStatistics("v", lo, hi, 0, 10, 5, 100);
    }
}
