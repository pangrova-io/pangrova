package org.pangrova.connector.paimon.read;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.pangrova.common.api.annotation.Internal;

/**
 * Extracts typed values from Paimon InternalRow by ordinal and DataType.
 * Centralizes the type-dispatch logic for row field access.
 */
@Internal
public final class PaimonRowExtractor {

    private PaimonRowExtractor() {}

    /** Extracts one exact SDK value without coercing its declared precision. */
    public static Object getValue(InternalRow row, int ordinal, DataType type) {
        if (row.isNullAt(ordinal)) {
            return null;
        }
        return extractNonNull(row, ordinal, type);
    }

    /** Canonical non-null TypedRow representation of the exact SDK value. */
    static Class<?> canonicalValueClass(DataType type) {
        return switch (type.getTypeRoot()) {
            case BOOLEAN -> Boolean.class;
            case TINYINT, SMALLINT, INTEGER, DATE, TIME_WITHOUT_TIME_ZONE -> Integer.class;
            case BIGINT -> Long.class;
            case FLOAT -> Float.class;
            case DOUBLE -> Double.class;
            case CHAR, VARCHAR -> String.class;
            case DECIMAL -> java.math.BigDecimal.class;
            case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> java.time.LocalDateTime.class;
            case BINARY, VARBINARY -> byte[].class;
            default -> Object.class;
        };
    }

    private static Object extractNonNull(InternalRow row, int ordinal, DataType type) {
        return switch (type.getTypeRoot()) {
            case BOOLEAN -> row.getBoolean(ordinal);
            case TINYINT -> row.getByte(ordinal);
            case SMALLINT -> row.getShort(ordinal);
            case INTEGER, DATE -> row.getInt(ordinal);
            case BIGINT -> row.getLong(ordinal);
            case FLOAT -> row.getFloat(ordinal);
            case DOUBLE -> row.getDouble(ordinal);
            case CHAR, VARCHAR -> row.getString(ordinal).toString();
            case DECIMAL -> {
                DecimalType dt = (DecimalType) type;
                yield row.getDecimal(ordinal, dt.getPrecision(), dt.getScale()).toBigDecimal();
            }
            // Paimon uses the declared precision to choose compact versus extended binary row layout.
            case TIMESTAMP_WITHOUT_TIME_ZONE ->
                    row.getTimestamp(ordinal, ((TimestampType) type).getPrecision()).toLocalDateTime();
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE ->
                    row.getTimestamp(ordinal, ((LocalZonedTimestampType) type).getPrecision()).toLocalDateTime();
            case BINARY, VARBINARY -> row.getBinary(ordinal);
            case TIME_WITHOUT_TIME_ZONE -> row.getInt(ordinal);
            default -> throw new IllegalArgumentException("Unsupported Paimon type: " + type.getTypeRoot());
        };
    }
}
