package org.pangrova.connector.paimon.write;

import org.pangrova.batch.api.reader.ReadableBatch;
import org.pangrova.batch.api.reader.ColumnOrdinalIndex;
import org.pangrova.connector.api.write.ExactValueCoercion;
import org.pangrova.protocol.substrait.generated.GeneratedTypeLayoutNaming;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;

import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Converts typed rows and detached columnar values to Paimon GenericRow.
 * Handles scalar coercion and recursive ARRAY, MAP, and ROW conversion.
 * Supports RowKind assignment for DELETE/UPDATE operations on primary key tables.
 */
@org.pangrova.common.api.annotation.Internal
public final class PaimonRowConverter {

    /** Nanoseconds in one millisecond, for nano-of-day to millis-of-day conversion. */
    private static final long NANOS_PER_MILLI = 1_000_000L;
    private static final int MILLIS_PER_DAY = 24 * 60 * 60 * 1_000;

    private final List<DataField> fields;

    public PaimonRowConverter(RowType rowType) {
        this.fields = rowType.getFields();
    }

    public GenericRow convert(TypedRow row) {
        return convert(row, RowKind.INSERT);
    }

    GenericRow convert(TypedRow row, RowKind rowKind) {
        Object[] values = new Object[fields.size()];
        for (int i = 0; i < fields.size(); i++) {
            ColumnValue cv = row.get(fields.get(i).name());
            values[i] = convertValue(ColumnValue.toRaw(cv), fields.get(i).type(), fields.get(i).name());
        }
        GenericRow genericRow = GenericRow.of(values);
        genericRow.setRowKind(rowKind);
        return genericRow;
    }

    /** Maps original target columns to a caller-owned columnar input. */
    public int[] columnOrdinals(List<String> columns) {
        var sourceOrdinals = ColumnOrdinalIndex.firstOccurrences(columns);
        int[] ordinals = new int[fields.size()];
        for (int column = 0; column < fields.size(); column++) {
            ordinals[column] = sourceOrdinals.ordinal(fields.get(column).name());
        }
        return ordinals;
    }

    /** Converts one original row without retaining the caller-owned batch. */
    public GenericRow convertColumnarRow(ReadableBatch batch, int row, int[] ordinals, RowKind rowKind) {
        GenericRow result = new GenericRow(rowKind, fields.size());
        for (int column = 0; column < fields.size(); column++) {
            Object value = ordinals[column] < 0 ? null : batch.value(row, ordinals[column]);
            result.setField(column, convertValue(value, fields.get(column).type(), fields.get(column).name()));
        }
        return result;
    }

    private Object convertValue(Object value, DataType type, String column) {
        if (value == null) {
            return null;
        }
        return switch (type.getTypeRoot()) {
            case VARCHAR, CHAR -> toBinaryString(value);
            case BIGINT -> ExactValueCoercion.toLong(value, column);
            case INTEGER -> ExactValueCoercion.toInt(value, column);
            case TINYINT -> ExactValueCoercion.toByte(value, column);
            case SMALLINT -> ExactValueCoercion.toShort(value, column);
            case DOUBLE -> ExactValueCoercion.toDouble(value, column);
            case FLOAT -> ExactValueCoercion.toFloat(value, column);
            case DATE -> toEpochDay(value, column);
            case TIME_WITHOUT_TIME_ZONE -> toTimeMillis(value, column);
            case DECIMAL -> toDecimal(value, (DecimalType) type, column);
            case VARBINARY, BINARY -> toBytes(value);
            case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE ->
                toPaimonTimestamp(value, DataTypeChecks.getPrecision(type), column);
            case ARRAY -> toArray(value, (ArrayType) type, column);
            case MAP -> toMap(value, (MapType) type, column);
            case ROW -> toRow(value, (RowType) type, column);
            default -> value;
        };
    }

    private GenericArray toArray(Object value, ArrayType type, String column) {
        List<?> elements = (List<?>) value;
        Object[] converted = new Object[elements.size()];
        for (int i = 0; i < elements.size(); i++) {
            converted[i] = convertValue(elements.get(i), type.getElementType(), column + "[]");
        }
        return new GenericArray(converted);
    }

    private GenericMap toMap(Object value, MapType type, String column) {
        Map<?, ?> entries = (Map<?, ?>) value;
        Map<Object, Object> converted = new LinkedHashMap<>(entries.size());
        // The SDK requires byte[] keys, but Java arrays use reference equality. Track
        // binary content separately without changing the keys passed to the native writer.
        Map<Object, Object> binaryKeys = switch (type.getKeyType().getTypeRoot()) {
            case BINARY, VARBINARY -> new HashMap<>(entries.size());
            default -> null;
        };
        for (Map.Entry<?, ?> entry : entries.entrySet()) {
            Object key = convertValue(entry.getKey(), type.getKeyType(), column + "[key]");
            Object convertedValue = convertValue(entry.getValue(), type.getValueType(), column + "[value]");
            if (binaryKeys != null && key instanceof byte[] bytes) {
                ExactValueCoercion.putUniqueMapEntry(binaryKeys, ByteBuffer.wrap(bytes), null, column);
                converted.put(key, convertedValue);
            } else {
                ExactValueCoercion.putUniqueMapEntry(converted, key, convertedValue, column);
            }
        }
        return new GenericMap(converted);
    }

    private GenericRow toRow(Object value, RowType type, String column) {
        List<DataField> nestedFields = type.getFields();
        GenericRow converted = new GenericRow(nestedFields.size());
        if (value instanceof Map<?, ?> entries) {
            // Arrow's StructVector exposes computed ROW positions as generated names.
            // Use that shape only when exact named binding does not apply.
            boolean named = hasNamedMembers(entries, nestedFields);
            if (!named && !hasCanonicalPositions(entries, nestedFields.size())) {
                throw new IllegalArgumentException(
                        "Paimon ROW source fields do not match target names or canonical positions in " + column);
            }
            for (int i = 0; i < nestedFields.size(); i++) {
                DataField field = nestedFields.get(i);
                String source = named ? field.name() : GeneratedTypeLayoutNaming.anonymousComputedField(i);
                converted.setField(i, convertValue(entries.get(source), field.type(),
                        column + "." + field.name()));
            }
        } else {
            List<?> values = (List<?>) value;
            for (int i = 0; i < Math.min(values.size(), nestedFields.size()); i++) {
                converted.setField(i, convertValue(values.get(i), nestedFields.get(i).type(),
                        column + "." + nestedFields.get(i).name()));
            }
        }
        return converted;
    }

    private static boolean hasNamedMembers(Map<?, ?> source, List<DataField> fields) {
        int found = 0;
        for (DataField field : fields) {
            if (source.containsKey(field.name())) {
                found++;
            } else if (!field.type().isNullable()) {
                return false;
            }
        }
        return found == source.size();
    }

    private static boolean hasCanonicalPositions(Map<?, ?> source, int fieldCount) {
        if (source.size() != fieldCount) {
            return false;
        }
        for (int i = 0; i < fieldCount; i++) {
            if (!source.containsKey(GeneratedTypeLayoutNaming.anonymousComputedField(i))) {
                return false;
            }
        }
        return true;
    }

    private static BinaryString toBinaryString(Object value) {
        return BinaryString.fromString(value.toString());
    }


    private static int toTimeMillis(Object value, String column) {
        int millis;
        if (value instanceof Number) {
            millis = ExactValueCoercion.toInt(value, column);
        } else {
            LocalTime time = value instanceof LocalTime local ? local : LocalTime.parse(value.toString());
            long nanos = time.toNanoOfDay();
            // The SDK stores TIME as integer millis. Keep the precise value or
            // require the caller to apply its explicit precision conversion.
            if (nanos % NANOS_PER_MILLI != 0) {
                throw new ArithmeticException("Paimon TIME cannot represent sub-millisecond value in " + column);
            }
            millis = Math.toIntExact(nanos / NANOS_PER_MILLI);
        }
        if (millis < 0 || millis >= MILLIS_PER_DAY) {
            throw new ArithmeticException("Paimon TIME is outside the day in " + column);
        }
        return millis;
    }

    private static org.apache.paimon.data.Decimal toDecimal(Object value, DecimalType type, String column) {
        java.math.BigDecimal bd;
        if (value instanceof java.math.BigDecimal bigDec) {
            bd = bigDec;
        } else if (value instanceof Float || value instanceof Double) {
            bd = ExactValueCoercion.binaryToDecimal((Number) value, type.getPrecision(), type.getScale(), column);
        } else if (value instanceof Number n) {
            bd = new java.math.BigDecimal(n.toString());
        } else {
            bd = new java.math.BigDecimal(value.toString());
        }
        // Paimon's SDK constructor rounds HALF_UP. A connector write must not
        // silently round an original typed value before its publication.
        try {
            bd = bd.setScale(type.getScale(), RoundingMode.UNNECESSARY);
        } catch (ArithmeticException lossy) {
            var failure = new ArithmeticException("Paimon DECIMAL requires an explicit scale conversion in " + column);
            failure.initCause(lossy);
            throw failure;
        }
        org.apache.paimon.data.Decimal decimal = org.apache.paimon.data.Decimal.fromBigDecimal(
                bd, type.getPrecision(), type.getScale());
        if (decimal == null) {
            throw new ArithmeticException("Decimal exceeds target precision: " + type);
        }
        return decimal;
    }

    private static byte[] toBytes(Object value) {
        if (value instanceof byte[] bytes) {
            return bytes;
        }
        if (value instanceof ByteBuffer buffer) {
            var view = buffer.duplicate();
            byte[] bytes = new byte[view.remaining()];
            view.get(bytes);
            return bytes;
        }
        return value.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    private static int toEpochDay(Object value, String column) {
        if (value instanceof Number) {
            return ExactValueCoercion.toInt(value, column);
        }
        LocalDate date = value instanceof LocalDate local ? local : LocalDate.parse(value.toString());
        return Math.toIntExact(date.toEpochDay());
    }

    private static Timestamp toPaimonTimestamp(Object value, int precision, String column) {
        Timestamp timestamp;
        if (value instanceof LocalDateTime ldt) {
            timestamp = Timestamp.fromLocalDateTime(ldt);
        } else if (value instanceof java.sql.Timestamp ts) {
            timestamp = Timestamp.fromSQLTimestamp(ts);
        } else {
            timestamp = Timestamp.fromLocalDateTime(LocalDateTime.parse(value.toString()));
        }
        // SDK Parquet millisecond and microsecond writers discard smaller fractions.
        // Validate the declared precision before staging, not after a changed value is committed.
        long nanos = Math.floorMod(timestamp.getMillisecond(), 1000L) * NANOS_PER_MILLI
                + timestamp.getNanoOfMillisecond();
        int unit = 1;
        for (int digit = precision; digit < 9; digit++) {
            unit *= 10;
        }
        if (nanos % unit != 0) {
            throw new ArithmeticException("Paimon TIMESTAMP requires explicit precision conversion in " + column);
        }
        return timestamp;
    }
}
