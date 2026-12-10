package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.Schema;
import org.apache.iceberg.SortKey;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Types;

import java.util.function.BiFunction;
import java.util.stream.Collectors;

/** One row-scoped official SDK transformed-key projection shared by the source and rolling output check. */
final class IcebergCompactionSortProjection {
    private final Schema schema;
    private final SortKey keys;
    private final InternalRecordWrapper directRow;
    private final boolean nestedKeys;

    IcebergCompactionSortProjection(Schema schema, SortOrder order) {
        SortOrder.checkCompatibility(order, schema);
        this.schema = schema;
        this.keys = new SortKey(schema, order);
        var topFields = schema.columns().stream().map(Types.NestedField::fieldId).collect(Collectors.toSet());
        this.nestedKeys = order.fields().stream().anyMatch(sort -> !topFields.contains(sort.sourceId()));
        this.directRow = nestedKeys ? null : new InternalRecordWrapper(schema.asStruct());
    }

    /** The action must finish or detach both row and key values before returning. */
    <T> T withRow(Record row, BiFunction<StructLike, SortKey, T> action) {
        // The SDK captures nested wrappers inside its type converters. Do not
        // retain a preceding nested source record across subsequent rows.
        var internal = nestedKeys ? new InternalRecordWrapper(schema.asStruct()) : directRow;
        try {
            keys.wrap(internal.wrap(row));
            return action.apply(internal, keys);
        } finally {
            for (int i = 0; i < keys.size(); i++) keys.set(i, null);
            internal.wrap(null);
        }
    }
}
