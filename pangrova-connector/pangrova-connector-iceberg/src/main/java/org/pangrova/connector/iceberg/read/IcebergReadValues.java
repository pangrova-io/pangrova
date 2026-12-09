package org.pangrova.connector.iceberg.read;

import org.apache.iceberg.StructLike;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.pangrova.types.value.ColumnValue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Detaches official SDK values into the existing format-neutral typed row contract. */
final class IcebergReadValues {

    private IcebergReadValues() {}

    static ColumnValue convert(Type type, Object value) {
        if (value == null) return new ColumnValue.NullValue();
        return switch (type.typeId()) {
            case STRUCT -> struct(type.asStructType(), (StructLike) value);
            case LIST -> array(type.asListType(), (List<?>) value);
            case MAP -> map(type.asMapType(), (Map<?, ?>) value);
            case TIMESTAMP, TIMESTAMP_NANO -> timestamp(value);
            default -> ColumnValue.of(value);
        };
    }

    private static ColumnValue timestamp(Object value) {
        // Typed rows represent a declared zoned timestamp as its UTC wall value, just like Arrow BatchValues.
        if (value instanceof java.time.OffsetDateTime time) {
            return new ColumnValue.TimestampValue(
                    time.withOffsetSameInstant(java.time.ZoneOffset.UTC).toLocalDateTime());
        }
        return ColumnValue.of(value);
    }

    private static ColumnValue.RowValue struct(Types.StructType type, StructLike value) {
        var fields = new ArrayList<Object>(type.fields().size());
        for (int i = 0; i < type.fields().size(); i++) {
            fields.add(raw(type.fields().get(i).type(), value.get(i, Object.class)));
        }
        return new ColumnValue.RowValue(fields);
    }

    private static ColumnValue.ArrayValue array(Types.ListType type, List<?> value) {
        var elements = new ArrayList<Object>(value.size());
        for (Object element : value) {
            elements.add(raw(type.elementType(), element));
        }
        return new ColumnValue.ArrayValue(elements);
    }

    private static ColumnValue.MapValue map(Types.MapType type, Map<?, ?> value) {
        var entries = new LinkedHashMap<Object, Object>();
        value.forEach((key, element) -> entries.put(raw(type.keyType(), key), raw(type.valueType(), element)));
        return new ColumnValue.MapValue(entries);
    }

    private static Object raw(Type type, Object value) {
        // Recursive canonical conversion snapshots SDK ByteBuffers and nested records before closing the reader.
        return ColumnValue.toRaw(convert(type, value));
    }
}
