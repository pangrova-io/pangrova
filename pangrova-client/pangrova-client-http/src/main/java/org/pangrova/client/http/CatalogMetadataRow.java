package org.pangrova.client.http;

import org.pangrova.transport.client.schema.ColumnDescriptor;
import org.pangrova.transport.client.ResultCursor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * One detached native metadata row with its actual stream columns and decoded values.
 * Values are caller-owned (including nested or binary values), not views over Flight buffers.
 */
public final class CatalogMetadataRow {
    private final List<ColumnDescriptor> columns;
    private final List<Object> values;

    private CatalogMetadataRow(ResultCursor source, List<ColumnDescriptor> columns) {
        this.columns = List.copyOf(columns);
        var decoded = new ArrayList<Object>(columns.size());
        for (int index = 0; index < columns.size(); index++) {
            decoded.add(source.value(index));
        }
        this.values = Collections.unmodifiableList(decoded);
    }

    static CatalogMetadataRow read(ResultCursor source, List<ColumnDescriptor> columns) {
        return new CatalogMetadataRow(source, columns);
    }

    /** Actual name/type/order descriptors, not a synthesized cross-format projection. */
    public List<ColumnDescriptor> columns() {
        return columns;
    }

    /** The detached typed value at the zero-based column index, including SQL null. */
    public Object value(int index) {
        return values.get(index);
    }

    /** Exact logical column name; absent columns are not silently treated as SQL null. */
    public Object value(String name) {
        for (int index = 0; index < columns.size(); index++) {
            if (columns.get(index).name().equals(name)) return value(index);
        }
        throw new IllegalArgumentException("Unknown native metadata column");
    }

    /** Unmodifiable row container in actual column order; values may be caller-owned mutable objects. */
    public List<Object> values() {
        return values;
    }
}
