package org.pangrova.client.jdbc;

import org.pangrova.transport.client.schema.CanonicalTypeDeclarations;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.JDBCType;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;

/**
 * Admits a bound value against the SQL type its caller declared through {@code setObject}.
 *
 * <p>This driver renders parameters as typed SQL literals inside statement text, so the literal it
 * emits is decided by the Java class of the value. A declared target type that the value cannot
 * render would therefore be discarded, and the statement would reach the engine as a different SQL
 * type than the caller asked for. Rejection happens here, before any request leaves the client.</p>
 *
 * <p>{@code scaleOrLength} stays advisory: precision and length limits belong to the target column
 * and are enforced by the Coordinator, which sees the exact literal.</p>
 */
final class JdbcTargetType {

    private JdbcTargetType() {}

    static Object normalize(Object value, int targetSqlType) throws SQLException {
        IntegerTarget target = IntegerTarget.forJdbcType(targetSqlType);
        if (value == null || target == null) {
            requireRenderable(value, targetSqlType);
            return value;
        }
        Class<?> type = value.getClass();
        try {
            long exact;
            if (type == Byte.class || type == Short.class || type == Integer.class || type == Long.class) {
                exact = ((Number) value).longValue();
            } else if (type == BigInteger.class) {
                exact = ((BigInteger) value).longValueExact();
            } else if (type == BigDecimal.class) {
                exact = ((BigDecimal) value).longValueExact();
            } else if (type == Double.class || type == Float.class) {
                double number = ((Number) value).doubleValue();
                if (!Double.isFinite(number)) {
                    throw new ArithmeticException("Non-finite value");
                }
                // Use the exact binary value, not the shortest round-tripping decimal string.
                exact = new BigDecimal(number).longValueExact();
            } else {
                throw new SQLException("Cannot bind " + target.name() + " from " + type.getName()
                        + "; expected a supported numeric class", "07006");
            }
            if (exact < target.minimum || exact > target.maximum) {
                throw new ArithmeticException("Value outside target integer range");
            }
            return new JdbcIntegerLiteral(target, exact);
        } catch (ArithmeticException invalid) {
            throw new SQLException("Cannot represent value exactly as " + target.name(), "22003", invalid);
        }
    }

    enum IntegerTarget {
        TINYINT(Byte.MIN_VALUE, Byte.MAX_VALUE),
        SMALLINT(Short.MIN_VALUE, Short.MAX_VALUE),
        INTEGER(Integer.MIN_VALUE, Integer.MAX_VALUE),
        BIGINT(Long.MIN_VALUE, Long.MAX_VALUE);

        private final long minimum;
        private final long maximum;

        IntegerTarget(long minimum, long maximum) {
            this.minimum = minimum;
            this.maximum = maximum;
        }

        private static IntegerTarget forJdbcType(int type) {
            return switch (type) {
                case Types.TINYINT -> TINYINT;
                case Types.SMALLINT -> SMALLINT;
                case Types.INTEGER -> INTEGER;
                case Types.BIGINT -> BIGINT;
                default -> null;
            };
        }
    }

    record JdbcIntegerLiteral(IntegerTarget target, long value) {
        String render() {
            return "CAST(" + value + " AS " + target.name() + ")";
        }
    }

    /**
     * Rejects a bound value that cannot render as the SQL type its caller declared.
     *
     * @param value bound value, {@code null} is accepted for every target type
     * @param targetSqlType declared {@link Types} code; {@code 0}, {@code OTHER} and {@code JAVA_OBJECT}
     *         ask the driver to derive the SQL type from the value
     * @throws SQLException when the value cannot render as the declared SQL type
     * @throws java.sql.SQLFeatureNotSupportedException for SQL types this driver cannot bind
     */
    private static void requireRenderable(Object value, int targetSqlType) throws SQLException {
        if (value == null || targetSqlType == 0 || targetSqlType == Types.OTHER
                || targetSqlType == Types.JAVA_OBJECT) {
            return;
        }
        switch (targetSqlType) {
            case Types.BIT, Types.BOOLEAN -> require(value, value instanceof Boolean, targetSqlType, "Boolean");
            // Types.REAL is this engine's 32-bit FLOAT and Types.FLOAT is double precision, so the two
            // admit different widths; treating them alike would report one code as two domains.
            case Types.REAL -> require(value, value instanceof Float, targetSqlType, "Float");
            case Types.FLOAT, Types.DOUBLE -> require(value, value instanceof Number number
                    && Math.abs(number.doubleValue()) <= Double.MAX_VALUE, targetSqlType, "Number");
            case Types.DECIMAL, Types.NUMERIC -> require(value, value instanceof Number, targetSqlType, "Number");
            case Types.CHAR, Types.NCHAR, Types.VARCHAR, Types.NVARCHAR, Types.LONGVARCHAR, Types.LONGNVARCHAR,
                    Types.CLOB, Types.NCLOB -> require(value, value instanceof String, targetSqlType, "String");
            case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY, Types.BLOB ->
                require(value, value instanceof byte[], targetSqlType, "byte[]");
            case Types.DATE -> require(value, value instanceof LocalDate || value instanceof java.sql.Date,
                    targetSqlType, "LocalDate or java.sql.Date");
            case Types.TIME -> require(value, value instanceof LocalTime || value instanceof Time,
                    targetSqlType, "LocalTime or java.sql.Time");
            case Types.TIMESTAMP -> require(value, value instanceof LocalDateTime || value instanceof Timestamp,
                    targetSqlType, "LocalDateTime or java.sql.Timestamp");
            case Types.TIMESTAMP_WITH_TIMEZONE -> require(value,
                    value instanceof OffsetDateTime || value instanceof ZonedDateTime || value instanceof Instant,
                    targetSqlType, "OffsetDateTime, ZonedDateTime or Instant");
            case Types.ARRAY -> require(value, value instanceof java.sql.Array, targetSqlType, "java.sql.Array");
            case Types.SQLXML -> throw new java.sql.SQLFeatureNotSupportedException(
                    "SQLXML parameters have no SQL literal form in this driver");
            default -> throw new java.sql.SQLFeatureNotSupportedException(
                    "Unsupported target SQL type for setObject: " + name(targetSqlType)
                            + " (use Types.OTHER to bind by the value's Java class)");
        }
    }

    private static void require(Object value, boolean matches, int targetSqlType, String expected)
            throws SQLException {
        if (!matches) {
            throw new SQLException("Cannot bind " + name(targetSqlType) + " from "
                    + value.getClass().getName() + "; expected " + expected, "07006");
        }
    }

    /**
     * Names a declared code by the domain this engine publishes for it, so a rejection tells the caller what
     * the driver will send rather than echoing one of the several JDBC aliases for the same domain.
     */
    private static String name(int targetSqlType) {
        return CanonicalTypeDeclarations.declarationRoot(targetSqlType)
                .map(root -> root + " (JDBC " + JDBCType.valueOf(targetSqlType).getName() + ")")
                .orElseGet(() -> "SQL type " + targetSqlType);
    }
}
