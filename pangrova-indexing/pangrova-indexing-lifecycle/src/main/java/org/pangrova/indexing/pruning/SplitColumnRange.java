package org.pangrova.indexing.pruning;

import org.pangrova.connector.api.index.statistics.FileColumnStatistics;
import org.pangrova.connector.api.metadata.ConnectorSplit;

import java.util.List;
import java.util.Map;

/** Conservative typed min/max envelope over every independently prunable file in a split. */
record SplitColumnRange(Comparable<Object> min, Comparable<Object> max) {
    boolean matches(Object value) {
        return value != null && value.getClass().equals(min.getClass()) && finite(value);
    }

    static SplitColumnRange complete(
            ConnectorSplit split, Map<String, List<FileColumnStatistics>> stats, String column) {
        SplitColumnRange range = null;
        for (var path : split.indexPruningFilePaths()) {
            var files = stats.get(path);
            if (files == null) return null;
            FileColumnStatistics selected = null;
            for (var item : files) {
                if (!column.equals(item.columnName())) continue;
                if (selected != null) return null;
                selected = item;
            }
            if (selected == null) return null;
            range = combine(range, selected);
            if (range == null) return null;
        }
        return range;
    }

    @SuppressWarnings("unchecked")
    private static SplitColumnRange combine(SplitColumnRange range, FileColumnStatistics stat) {
        var lo = (Comparable<Object>) stat.minValue();
        var hi = (Comparable<Object>) stat.maxValue();
        if (lo == null || hi == null || !lo.getClass().equals(hi.getClass())
                || !finite(lo) || !finite(hi) || lo.compareTo(hi) > 0) {
            return null;
        }
        if (range == null) return new SplitColumnRange(lo, hi);
        if (!range.matches(lo)) return null;
        return new SplitColumnRange(lo.compareTo(range.min()) < 0 ? lo : range.min(),
                hi.compareTo(range.max()) > 0 ? hi : range.max());
    }

    private static boolean finite(Object value) {
        return !(value instanceof Double d && !Double.isFinite(d))
                && !(value instanceof Float f && !Float.isFinite(f));
    }
}
