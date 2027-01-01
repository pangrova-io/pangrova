package org.pangrova.connector.iceberg;

import org.apache.iceberg.NullOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.types.Type.TypeID;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.util.ZOrderByteUtils;
import org.pangrova.connector.api.enums.ClusteringMode;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Stores one sort declaration and computes the physical keys for its rewrite. */
record IcebergClusteringOrder(ClusteringMode mode, List<NestedField> fields, String generation) {
    private static final int KEY_BYTES = Long.BYTES;

    static void set(Table table, List<String> names, ClusteringMode mode) {
        var fields = IcebergClusteringDefinition.columns(table.schema(), names, mode);
        var transaction = table.newTransaction();
        var replacement = transaction.replaceSortOrder();
        if (mode == ClusteringMode.LINEAR) {
            names.forEach(name -> replacement.asc(name, NullOrder.NULLS_LAST));
        }
        replacement.commit();
        var update = transaction.updateProperties();
        IcebergClusteringDefinition.properties(fields, mode, UUID.randomUUID()).forEach(update::set);
        update.commit();
        transaction.commitTransaction();
    }

    static Optional<IcebergClusteringOrder> read(Table table) {
        return IcebergClusteringDefinition.read(table.schema(),table.properties(),table.sortOrder())
                .map(value->new IcebergClusteringOrder(value.mode(),value.fields(),value.generation()));
    }

    List<String> columnNames() {
        return fields.stream().map(NestedField::name).toList();
    }

    void arrange(Table table, List<Record> rows) {
        if (mode == ClusteringMode.LINEAR) {
            IcebergCompactionExecutor.sortBySortOrder(rows, table.sortOrder(), table.schema());
        } else {
            interleave(rows);
        }
    }

    void interleave(List<Record> rows) {
        var keys = new IdentityHashMap<Record, byte[]>(rows.size());
        for (Record row : rows) {
            byte[][] axes = new byte[fields.size()][];
            for (int index = 0; index < fields.size(); index++) {
                var field = fields.get(index);
                axes[index] = orderedAxis(row.getField(field.name()), field.type().typeId());
            }
            int width = axes.length * (KEY_BYTES + 1);
            keys.put(row, ZOrderByteUtils.interleaveBits(axes, width, ByteBuffer.allocate(width)));
        }
        rows.sort(Comparator.comparing(keys::get, Arrays::compareUnsigned));
    }

    private static byte[] orderedAxis(Object value, TypeID type) {
        var axis = ByteBuffer.allocate(KEY_BYTES + 1);
        if (value == null) {
            axis.put((byte) 1);
            return axis.array();
        }
        axis.put((byte) 0);
        switch (type) {
            case BOOLEAN -> axis.put((byte) (Boolean.TRUE.equals(value) ? 1 : 0));
            case INTEGER, LONG -> axis.putLong(((Number) value).longValue() ^ Long.MIN_VALUE);
            case FLOAT, DOUBLE -> {
                long bits = Double.doubleToLongBits(((Number) value).doubleValue());
                axis.putLong(bits < 0 ? ~bits : bits ^ Long.MIN_VALUE);
            }
            case STRING -> {
                byte[] text = value.toString().getBytes(StandardCharsets.UTF_8);
                axis.put(text, 0, Math.min(KEY_BYTES, text.length));
            }
            default -> throw new IllegalStateException("Unsupported INTERLEAVE key type: " + type);
        }
        return axis.array();
    }
}
