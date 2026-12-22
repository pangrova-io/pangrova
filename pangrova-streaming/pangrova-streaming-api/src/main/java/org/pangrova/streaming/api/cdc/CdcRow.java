package org.pangrova.streaming.api.cdc;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.pangrova.common.numeric.NumberConversions;

/**
 * Strong-typed immutable row model for CDC events.
 *
 * <p>Replaces {@code Map<String, Object>} / {@code TypedRow.fromRawMap()} in the CDC path.
 * Holds column name → value mappings with explicit types, supports schema evolution
 * (unknown fields preserved, missing fields default to null).</p>
 *
 * <p>The column map and binary-containing collections are defensively copied and unmodifiable.
 * Binary values expose independent read-only buffers; moving one consumer's cursor does not
 * alter the stored value or another consumer's view.</p>
 */
public final class CdcRow {

    private final Map<String, Object> columns;
    private final Set<String> binaryColumns;

    private CdcRow(Map<String, Object> columns) {
        Map<String, Object> detached = new LinkedHashMap<>(columns);
        Set<String> binary = new HashSet<>();
        columns.forEach((name, value) -> {
            if (containsBinary(value)) {
                detached.put(name, binaryValue(value, true));
                binary.add(name);
            }
        });
        this.columns = Collections.unmodifiableMap(detached);
        binaryColumns = Collections.unmodifiableSet(binary);
    }

    private static boolean containsBinary(Object value) {
        if (value instanceof byte[] || value instanceof ByteBuffer) {
            return true;
        }
        if (value instanceof List<?> list) {
            return list.stream().anyMatch(CdcRow::containsBinary);
        }
        if (value instanceof Map<?, ?> map) {
            return map.values().stream().anyMatch(CdcRow::containsBinary);
        }
        return false;
    }

    private static Object binaryValue(Object value, boolean own) {
        if (value instanceof byte[] bytes) {
            return ByteBuffer.wrap(bytes.clone()).asReadOnlyBuffer();
        }
        if (value instanceof ByteBuffer buffer) {
            var view = buffer.asReadOnlyBuffer();
            if (!own) {
                return view;
            }
            var copy = ByteBuffer.allocate(view.remaining());
            copy.put(view).flip();
            return copy.asReadOnlyBuffer();
        }
        if (value instanceof List<?> list) {
            List<Object> copy = new ArrayList<>(list.size());
            list.forEach(element -> copy.add(binaryValue(element, own)));
            return Collections.unmodifiableList(copy);
        }
        if (value instanceof Map<?, ?> map) {
            Map<Object, Object> copy = new LinkedHashMap<>();
            map.forEach((key, element) -> copy.put(key, binaryValue(element, own)));
            return Collections.unmodifiableMap(copy);
        }
        return value;
    }

    /**
     * Creates a CdcRow from a column map. Null values are preserved as explicit entries.
     *
     * @param columns column name → value pairs (must not be null)
     * @return immutable CdcRow
     */
    public static CdcRow of(Map<String, Object> columns) {
        Objects.requireNonNull(columns, "columns must not be null");
        return new CdcRow(columns);
    }

    /** Returns the value for the given column, or null if absent. */
    public Object get(String column) {
        Object value = columns.get(column);
        return binaryColumns.contains(column) ? binaryValue(value, false) : value;
    }

    /** Returns the value as a String, or null if absent or not a String. */
    public String getString(String column) {
        Object val = columns.get(column);
        return val instanceof String s ? s : (val != null ? val.toString() : null);
    }

    /** Returns the value as a long, or defaultValue if absent or not numeric. */
    public long getLong(String column, long defaultValue) {
        return NumberConversions.toLong(columns.get(column), defaultValue);
    }

    /** Returns the value as a double, or defaultValue if absent or not numeric. */
    public double getDouble(String column, double defaultValue) {
        return NumberConversions.toDouble(columns.get(column), defaultValue);
    }

    /** Returns the value as a boolean, or defaultValue if absent or not boolean. */
    public boolean getBoolean(String column, boolean defaultValue) {
        Object val = columns.get(column);
        if (val instanceof Boolean b) return b;
        return defaultValue;
    }

    /** Returns true if this row contains the given column (even if value is null). */
    public boolean containsColumn(String column) {
        return columns.containsKey(column);
    }

    /** Returns the set of column names in insertion order. */
    public Set<String> columnNames() {
        return columns.keySet();
    }

    /** Returns the number of columns. */
    public int columnCount() {
        return columns.size();
    }

    /** Returns an unmodifiable map with independent binary cursors. */
    public Map<String, Object> toMap() {
        if (binaryColumns.isEmpty()) {
            return columns;
        }
        Map<String, Object> view = new LinkedHashMap<>(columns);
        binaryColumns.forEach(column -> view.put(column, binaryValue(columns.get(column), false)));
        return Collections.unmodifiableMap(view);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof CdcRow other)) return false;
        return columns.equals(other.columns);
    }

    @Override
    public int hashCode() {
        return columns.hashCode();
    }

    @Override
    public String toString() {
        return "CdcRow{columns=" + columns + "}";
    }
}
