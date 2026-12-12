package org.pangrova.batch.api.reader;

import org.pangrova.common.api.annotation.Experimental;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Detached first-occurrence column ordinals for one ordered batch schema. */
@Experimental
public final class ColumnOrdinalIndex {
    private final Map<String, Integer> ordinals = new HashMap<>();

    private ColumnOrdinalIndex(List<String> columns) {
        int ordinal = 0;
        for (String column : Objects.requireNonNull(columns, "source columns")) {
            ordinals.putIfAbsent(column, ordinal++);
        }
    }

    /**
     * Snapshots source names in one pass. Duplicate names retain the first
     * ordinal, exactly as List.indexOf; no caller list is retained.
     */
    public static ColumnOrdinalIndex firstOccurrences(List<String> columns) {
        return new ColumnOrdinalIndex(columns);
    }

    /** Returns the first original ordinal, or -1 for a missing target column. */
    public int ordinal(String column) {
        return ordinals.getOrDefault(column, -1);
    }
}
