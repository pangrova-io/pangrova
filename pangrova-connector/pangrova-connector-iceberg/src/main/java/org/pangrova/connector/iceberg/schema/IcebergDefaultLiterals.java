package org.pangrova.connector.iceberg.schema;

import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.UUID;

/** Converts neutral DDL defaults to the exact selected Iceberg primitive declaration. */
public final class IcebergDefaultLiterals {
    private IcebergDefaultLiterals() {}

    private static Literal<?> raw(Object value) {
        if (value instanceof Number number) return numeric(number);
        if (value instanceof String text) return Literal.of(text);
        if (value instanceof Boolean flag) return Literal.of(flag);
        if (value instanceof UUID uuid) return Literal.of(uuid);
        if (value instanceof byte[] bytes) return Literal.of(bytes);
        throw new IllegalArgumentException("Unsupported default value type: " + value.getClass().getName());
    }

    /** Selects the exact official primitive type for both CREATE and ALTER declarations. */
    public static Literal<?> convert(Object value, Type type) {
        if (!(type instanceof Type.PrimitiveType primitive)) {
            throw new IllegalArgumentException("Default values for non-primitive column type " + type
                    + " are unsupported");
        }
        if (primitive instanceof Types.DecimalType decimal) {
            return decimalLiteral(value, decimal);
        }
        Literal<?> converted = forTarget(value, primitive).to(primitive);
        if (converted == null) {
            throw new IllegalArgumentException("Default value " + value + " cannot be cast to " + type);
        }
        return converted;
    }

    private static Literal<?> decimalLiteral(Object value, Types.DecimalType type) {
        // Avoid selecting the enum's generic DECIMAL precision/scale or allowing
        // the SDK's numeric casts to round a declared exact SQL decimal.
        BigDecimal decimal;
        if (value instanceof BigDecimal exact) {
            decimal = exact;
        } else if (value instanceof Integer || value instanceof Long) {
            decimal = BigDecimal.valueOf(((Number) value).longValue());
        } else if (value instanceof String text) {
            decimal = new BigDecimal(text);
        } else if (value instanceof Double || value instanceof Float) {
            decimal = BigDecimal.valueOf(((Number) value).doubleValue());
        } else {
            throw new IllegalArgumentException("Default value cannot be cast to " + type);
        }
        BigDecimal exact = decimal.setScale(type.scale(), RoundingMode.UNNECESSARY);
        if (exact.precision() > type.precision()) {
            throw new IllegalArgumentException("Default value exceeds declared precision " + type);
        }
        return Literal.of(exact);
    }

    private static Literal<?> forTarget(Object value, Type.PrimitiveType type) {
        if (value instanceof LocalDate date) {
            requireType(type.typeId() == Type.TypeID.DATE, type);
            return Literal.of(date.toString());
        }
        if (value instanceof LocalTime time) {
            requireType(type.typeId() == Type.TypeID.TIME && time.getNano() % 1_000 == 0, type);
            return Literal.of(time.toString());
        }
        if (value instanceof LocalDateTime timestamp) {
            requireTimestamp(type, false, timestamp.getNano());
            return Literal.of(timestamp.toString());
        }
        if (value instanceof Instant timestamp) {
            requireTimestamp(type, true, timestamp.getNano());
            return Literal.of(timestamp.toString());
        }
        if (value instanceof OffsetDateTime timestamp) {
            requireTimestamp(type, true, timestamp.getNano());
            return Literal.of(timestamp.toString());
        }
        return raw(value);
    }

    private static void requireTimestamp(Type.PrimitiveType type, boolean zoned, int nanos) {
        boolean exact = type instanceof Types.TimestampType micros && micros.shouldAdjustToUTC() == zoned
                && nanos % 1_000 == 0;
        exact |= type instanceof Types.TimestampNanoType nano && nano.shouldAdjustToUTC() == zoned;
        // SDK ISO-literal binding selects the correct epoch unit. A bare long
        // would be interpreted as microseconds when converted to TIMESTAMP_NANO.
        requireType(exact, type);
    }

    private static void requireType(boolean exact, Type type) {
        if (!exact) throw new IllegalArgumentException("Default value cannot be cast exactly to " + type);
    }

    private static Literal<?> numeric(Number value) {
        if (value instanceof Long number) return Literal.of(number);
        if (value instanceof Integer number) return Literal.of(number);
        if (value instanceof Double number) return Literal.of(number);
        if (value instanceof Float number) return Literal.of((double) number);
        if (value instanceof BigDecimal number) return Literal.of(number);
        throw new IllegalArgumentException("Unsupported numeric default value type: " + value.getClass().getName());
    }
}
