package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.NullOrder;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortDirection;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.util.ByteBuffers;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Sequential output order verification using Iceberg's own transformed keys
 * and primitive comparators. No whole-group data buffer is allocated; the
 * preceding key is detached from SDK reader buffers.
 */
final class IcebergCompactionSortKeys {
    private final IcebergCompactionSortProjection projection;
    private final List<Comparator<Object>> comparators;
    private final Object[] previous;
    private boolean seen;
    private long previousOrdinal = -1;

    IcebergCompactionSortKeys(Schema schema, SortOrder order) {
        this.projection = new IcebergCompactionSortProjection(schema, order);
        var keys = new ArrayList<Comparator<Object>>(order.fields().size());
        for (var field : order.fields()) {
            var type = field.transform().getResultType(schema.findType(field.sourceId()));
            Comparator<Object> comparator = Comparators.forType(type.asPrimitiveType());
            if (field.direction() == SortDirection.DESC) comparator = comparator.reversed();
            keys.add(field.nullOrder() == NullOrder.NULLS_FIRST
                    ? Comparators.<Object>nullsFirst().thenComparing(comparator)
                    : Comparators.<Object>nullsLast().thenComparing(comparator));
        }
        this.comparators = List.copyOf(keys);
        this.previous = new Object[comparators.size()];
    }

    void requireNext(Record row) {
        requireNext(row, -1);
    }

    void requireNext(Record row, long ordinal) {
        if (ordinal < -1) throw new IllegalArgumentException("Invalid original physical ordinal");
        projection.withRow(row, (internal, keys) -> {
            if (seen) {
                boolean tie = true;
                for (int i = 0; i < previous.length; i++) {
                    int result = comparators.get(i).compare(previous[i], keys.get(i, Object.class));
                    if (result > 0) {
                        throw new IllegalStateException(
                                "Iceberg compaction output differs from its declared sort order");
                    }
                    if (result < 0) {
                        tie = false;
                        break;
                    }
                }
                if (tie && ordinal >= 0 && previousOrdinal >= ordinal) {
                    throw new IllegalStateException("Iceberg Native output changed the original order of equal keys");
                }
            }
            for (int i = 0; i < previous.length; i++) {
                previous[i] = detach(keys.get(i, Object.class));
            }
            previousOrdinal = ordinal;
            seen = true;
            return null;
        });
    }

    /** Iceberg primitive keys are immutable except potentially borrowed strings and binary buffers. */
    private static Object detach(Object value) {
        if (value instanceof ByteBuffer buffer) return ByteBuffers.copy(buffer);
        if (value instanceof CharSequence text) return text.toString();
        return value;
    }
}
