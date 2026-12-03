package org.pangrova.indexing.pruning;

import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.indexing.api.pruning.TopKBoundary;
import org.pangrova.connector.api.index.statistics.FileColumnStatistics;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/**
 * Prunes splits for ORDER BY ... LIMIT queries using runtime Top-K boundaries.
 *
 * <p>Orders splits by min/max of the ORDER BY column so the top-k heap fills
 * with good values early. Once a boundary is reported by a worker, prunes
 * remaining splits where the file's range cannot contribute to the top-k.</p>
 */
public final class TopKSplitPruner {

    /**
     * Orders splits by the min (ASC) or max (DESC) of the ORDER BY column.
     */
    @SuppressWarnings("unchecked")
    public List<ConnectorSplit> orderByStatistics(
            List<ConnectorSplit> splits,
            Map<String, List<FileColumnStatistics>> statsMap,
            String orderByColumn, boolean descending) {
        List<ConnectorSplit> sorted = new ArrayList<>(splits);
        Map<ConnectorSplit, Comparable<Object>> keys = new java.util.IdentityHashMap<>();
        for (var split : splits) {
            keys.put(split, extractSortKey(split, statsMap, orderByColumn, descending));
        }
        Comparator<Comparable<Object>> compare = (left, right) -> left.getClass().equals(right.getClass())
                ? left.compareTo(right) : left.getClass().getName().compareTo(right.getClass().getName());
        sorted.sort(Comparator.comparing(keys::get, Comparator.nullsLast(descending ? compare.reversed() : compare)));
        return List.copyOf(sorted);
    }

    /**
     * Prunes splits where the file's range cannot contribute to the top-k result.
     * For DESC: prune files where max < boundary.
     * For ASC: prune files where min > boundary.
     */
    @SuppressWarnings("unchecked")
    public List<ConnectorSplit> applyBoundary(
            List<ConnectorSplit> remaining,
            Map<String, List<FileColumnStatistics>> statsMap,
            TopKBoundary boundary) {
        List<ConnectorSplit> result = new ArrayList<>(remaining.size());
        for (ConnectorSplit split : remaining) {
            if (!canPrune(split, statsMap, boundary)) {
                result.add(split);
            }
        }
        return List.copyOf(result);
    }

    @SuppressWarnings("unchecked")
    private static boolean canPrune(ConnectorSplit split,
                                    Map<String, List<FileColumnStatistics>> statsMap,
                                    TopKBoundary boundary) {
        var range = SplitColumnRange.complete(split, statsMap, boundary.orderByColumn());
        if (range == null || !range.matches(boundary.boundaryValue())) return false;
        return boundary.descending()
                ? range.max().compareTo(boundary.boundaryValue()) < 0
                : range.min().compareTo(boundary.boundaryValue()) > 0;
    }

    private static Comparable<Object> extractSortKey(
            ConnectorSplit split, Map<String, List<FileColumnStatistics>> stats,
            String column, boolean descending) {
        var range = SplitColumnRange.complete(split, stats, column);
        return range == null ? null : (descending ? range.max() : range.min());
    }
}
