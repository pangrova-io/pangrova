package org.pangrova.indexing.pruning;

import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.indexing.api.pruning.JoinPruningSummary;
import org.pangrova.connector.api.index.statistics.FileColumnStatistics;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Prunes probe-side splits using build-side value summaries from JOIN operations.
 *
 * <p>After the hash join build phase completes, the worker reports a
 * {@link JoinPruningSummary} with the build-side min/max range. Probe-side
 * splits whose join column range is completely disjoint from the build side
 * can be safely skipped.</p>
 */
public final class JoinSplitPruner {

    /**
     * Prunes probe-side splits where the file's join column range is
     * completely disjoint from the build-side range.
     */
    @SuppressWarnings("unchecked")
    public List<ConnectorSplit> applyBuildSideSummary(
            List<ConnectorSplit> probeSplits,
            Map<String, List<FileColumnStatistics>> probeStats,
            JoinPruningSummary summary) {
        Comparable<Object> buildMin = (Comparable<Object>) summary.buildSideMin();
        Comparable<Object> buildMax = (Comparable<Object>) summary.buildSideMax();
        if (buildMin == null || buildMax == null) {
            return probeSplits;
        }
        List<ConnectorSplit> result = new ArrayList<>(probeSplits.size());
        for (ConnectorSplit split : probeSplits) {
            if (!isDisjoint(split, probeStats, summary.joinColumn(), buildMin, buildMax)) {
                result.add(split);
            }
        }
        return List.copyOf(result);
    }

    @SuppressWarnings("unchecked")
    private static boolean isDisjoint(ConnectorSplit split,
                                      Map<String, List<FileColumnStatistics>> probeStats,
                                      String joinColumn,
                                      Comparable<Object> buildMin, Comparable<Object> buildMax) {
        var range = SplitColumnRange.complete(split, probeStats, joinColumn);
        return range != null && range.matches(buildMin) && range.matches(buildMax)
                && buildMin.compareTo(buildMax) <= 0
                && (range.max().compareTo(buildMin) < 0 || range.min().compareTo(buildMax) > 0);
    }
}
