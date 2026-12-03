package org.pangrova.connector.api.index.predicate;

import org.pangrova.common.api.annotation.Experimental;

import java.util.HashSet;
import java.util.List;

/** Complete non-null equality of one ordered composite index key, not a scalar column predicate. */
@Experimental
public record CompositeEqual(List<String> columns, List<Comparable<?>> values) implements IndexPredicate {
    private static final int MAX_COMPONENTS = 1024;

    public CompositeEqual {
        columns = List.copyOf(columns);
        values = List.copyOf(values);
        if (columns.size() < 2 || columns.size() > MAX_COMPONENTS || columns.size() != values.size()
                || new HashSet<>(columns).size() != columns.size() || columns.stream().anyMatch(String::isBlank)
                || values.stream().anyMatch(value -> !supports(value))) {
            throw new IllegalArgumentException("Composite equality requires complete ordered typed scalar values");
        }
    }

    /** Routing anchor only; individual columns are not independent tuple predicates. */
    @Override
    public String column() {
        return columns.get(0);
    }

    /** Initial exact SQL/Native contract; unsupported types do not enter tuple pruning. */
    public static boolean supports(Comparable<?> value) {
        if (value instanceof Integer || value instanceof Long) {
            return true;
        }
        return value instanceof String text && text.codePoints()
                .noneMatch(codepoint -> codepoint >= Character.MIN_SURROGATE && codepoint <= Character.MAX_SURROGATE);
    }
}
