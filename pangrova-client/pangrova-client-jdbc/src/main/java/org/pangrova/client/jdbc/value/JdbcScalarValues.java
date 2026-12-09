package org.pangrova.client.jdbc.value;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.SQLFeatureNotSupportedException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/** Shared JDBC scalar conversions over one already detached cell, never over a whole result or FILE. */
public final class JdbcScalarValues {
    private static final String INVALID_VALUE = "22018";
    private static final String OUT_OF_RANGE = "22003";
    private static final int MAX_DECIMAL_SCALE = 38;
    private static final Map<Class<?>, Conversion> OBJECT_CONVERSIONS = Map.ofEntries(
            Map.entry(Byte.class, JdbcScalarValues::tinyInt),
            Map.entry(Short.class, JdbcScalarValues::smallInt),
            Map.entry(Integer.class, JdbcScalarValues::integer),
            Map.entry(Long.class, JdbcScalarValues::bigInt),
            Map.entry(Float.class, JdbcScalarValues::floatValue),
            Map.entry(Double.class, JdbcScalarValues::doubleValue),
            Map.entry(Boolean.class, JdbcScalarValues::bool),
            Map.entry(BigDecimal.class, JdbcScalarValues::decimal),
            Map.entry(byte[].class, JdbcScalarValues::bytes),
            Map.entry(String.class, JdbcScalarValues::string),
            Map.entry(Object.class, value -> value),
            Map.entry(UUID.class, JdbcScalarValues::uuid),
            Map.entry(LocalDate.class, value -> JdbcTemporalValues.exact(value, LocalDate.class)),
            Map.entry(LocalTime.class, value -> JdbcTemporalValues.exact(value, LocalTime.class)),
            Map.entry(LocalDateTime.class, value -> JdbcTemporalValues.exact(value, LocalDateTime.class)),
            Map.entry(OffsetDateTime.class, value -> JdbcTemporalValues.exact(value, OffsetDateTime.class)),
            Map.entry(Instant.class, JdbcTemporalValues::instant),
            Map.entry(Date.class, JdbcTemporalValues::date),
            Map.entry(Time.class, JdbcTemporalValues::time),
            Map.entry(Timestamp.class, JdbcTemporalValues::timestamp));

    private JdbcScalarValues() {}

    /** Converts a detached cell to its JDBC string representation. */
    public static String string(Object value) {
        if (value == null) return null;
        if (value instanceof float[] vector) return Arrays.toString(vector);
        if (value instanceof double[] vector) return Arrays.toString(vector);
        if (value instanceof Float[] vector) return Arrays.toString(vector);
        if (value instanceof Double[] vector) return Arrays.toString(vector);
        if (value instanceof byte[] binary) return HexFormat.of().formatHex(binary);
        return value.toString();
    }

    /** Converts a detached cell to a JDBC boolean. */
    public static boolean bool(Object value) throws SQLException {
        if (value == null) return false;
        if (value instanceof Boolean bool) return bool;
        if (value instanceof String text) {
            return switch (text.trim().toLowerCase(Locale.ROOT)) {
                case "0", "false" -> false;
                case "1", "true" -> true;
                default -> throw invalid("BOOLEAN", null);
            };
        }
        if (value instanceof Number) {
            BigDecimal number = decimal(value);
            if (number.compareTo(BigDecimal.ZERO) == 0) return false;
            if (number.compareTo(BigDecimal.ONE) == 0) return true;
        }
        throw invalid("BOOLEAN", null);
    }

    /** Converts a detached cell to a signed byte. */
    public static byte tinyInt(Object value) throws SQLException {
        return (byte) boundedInteger(value, Byte.MIN_VALUE, Byte.MAX_VALUE);
    }

    /** Converts a detached cell to a signed short. */
    public static short smallInt(Object value) throws SQLException {
        return (short) boundedInteger(value, Short.MIN_VALUE, Short.MAX_VALUE);
    }

    /** Converts a detached cell to a signed integer. */
    public static int integer(Object value) throws SQLException {
        return (int) boundedInteger(value, Integer.MIN_VALUE, Integer.MAX_VALUE);
    }

    private static boolean isIntegral(Object value) {
        return value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long;
    }

    private static long boundedInteger(Object value, long min, long max) throws SQLException {
        long number = bigInt(value);
        if (number < min || number > max) throw range(null);
        return number;
    }

    /** Converts a detached cell to a signed long. */
    public static long bigInt(Object value) throws SQLException {
        if (value == null) return 0L;
        if (isIntegral(value)) {
            return ((Number) value).longValue();
        }
        try {
            if (value instanceof Double || value instanceof Float) {
                double number = ((Number) value).doubleValue();
                if (!Double.isFinite(number)) throw range(null);
                // Preserve the exact binary integer at the signed 64-bit boundary.
                return new BigDecimal(number).longValueExact();
            }
            return decimal(value).longValueExact();
        } catch (ArithmeticException failure) {
            throw range(failure);
        }
    }

    /** Converts a detached cell to a JDBC decimal. */
    public static BigDecimal decimal(Object value) throws SQLException {
        if (value == null) return null;
        if (value instanceof BigDecimal amount) return amount;
        if (value instanceof BigInteger integer) return new BigDecimal(integer);
        if (isIntegral(value)) {
            return BigDecimal.valueOf(((Number) value).longValue());
        }
        if (value instanceof Boolean bool) return bool ? BigDecimal.ONE : BigDecimal.ZERO;
        if (value instanceof Double number) {
            if (!Double.isFinite(number)) throw range(null);
            return BigDecimal.valueOf(number);
        }
        if (value instanceof Float number) {
            if (!Float.isFinite(number)) throw range(null);
            return new BigDecimal(Float.toString(number));
        }
        if (value instanceof String text) {
            try {
                return new BigDecimal(text.trim());
            } catch (NumberFormatException failure) {
                throw invalid("DECIMAL", failure);
            }
        }
        throw invalid("DECIMAL", null);
    }

    /** Converts a detached cell to a JDBC decimal. */
    public static BigDecimal decimal(Object value, int scale) throws SQLException {
        BigDecimal amount = decimal(value);
        if (amount == null) return null;
        // Pangrova DECIMAL supports at most 38 fractional digits. Avoid an unbounded
        // allocation from the deprecated caller-supplied scale.
        if (scale < 0 || scale > MAX_DECIMAL_SCALE) throw range(null);
        long places = (long) amount.precision() - amount.scale() + scale;
        if (amount.signum() != 0 && (places > MAX_DECIMAL_SCALE
                || Math.abs((long) amount.scale() - scale) > MAX_DECIMAL_SCALE)) {
            throw range(null);
        }
        try {
            return amount.setScale(scale, RoundingMode.UNNECESSARY);
        } catch (ArithmeticException failure) {
            throw range(failure);
        }
    }

    /** Converts a detached cell to a double. */
    public static double doubleValue(Object value) throws SQLException {
        if (value == null) return 0.0;
        if (value instanceof Double number) return number;
        if (value instanceof Float number) return number.doubleValue();
        if (isIntegral(value)) {
            return ((Number) value).doubleValue();
        }
        BigDecimal amount = decimal(value);
        double converted = amount.doubleValue();
        if (!Double.isFinite(converted) || (converted == 0.0 && amount.signum() != 0)) throw range(null);
        return converted;
    }

    /** Converts a detached cell to a float. */
    public static float floatValue(Object value) throws SQLException {
        if (value == null) return 0.0f;
        if (value instanceof Float number) return number;
        if (value instanceof Double number) {
            float converted = number.floatValue();
            if (Double.isFinite(number) && (!Float.isFinite(converted)
                    || (converted == 0.0f && number != 0.0))) {
                throw range(null);
            }
            return converted;
        }
        if (isIntegral(value)) {
            return ((Number) value).floatValue();
        }
        BigDecimal amount = decimal(value);
        float converted = amount.floatValue();
        if (!Float.isFinite(converted) || (converted == 0.0f && amount.signum() != 0)) throw range(null);
        return converted;
    }

    /** Returns the binary representation of a detached cell. */
    public static byte[] bytes(Object value) throws SQLException {
        if (value == null) return null;
        if (value instanceof byte[] binary) return binary;
        throw invalid("VARBINARY", null);
    }

    /** Converts a detached cell to the explicitly requested JDBC target type. */
    public static <T> T object(Object value, Class<T> type) throws SQLException {
        if (type == null) throw new SQLException("Requested Java type is required", "HY009");
        Conversion conversion = OBJECT_CONVERSIONS.get(type);
        if (conversion == null) {
            throw new SQLFeatureNotSupportedException("Unsupported JDBC scalar target type: " + type.getName());
        }
        return value == null ? null : type.cast(conversion.convert(value));
    }

    private static UUID uuid(Object value) throws SQLException {
        if (value instanceof UUID uuid) return uuid;
        throw invalid("UUID", null);
    }

    @FunctionalInterface
    private interface Conversion {
        Object convert(Object value) throws SQLException;
    }

    private static SQLException invalid(String target, Throwable cause) {
        return new SQLException("Cannot convert result cell to " + target, INVALID_VALUE, cause);
    }

    private static SQLException range(Throwable cause) {
        return new SQLException("Numeric result cannot be represented without overflow or truncation",
                OUT_OF_RANGE, cause);
    }
}
