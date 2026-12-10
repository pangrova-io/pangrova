package org.pangrova.client.jdbc;

import org.pangrova.transport.client.schema.CanonicalTypeDeclarations;

import java.math.BigDecimal;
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

    /**
     * Rejects a bound value that cannot render as the SQL type its caller declared.
     *
     * @param value bound value, {@code null} is accepted for every target type
     * @param targetSqlType declared {@link Types} code; {@code 0}, {@code OTHER} and {@code JAVA_OBJECT}
     *         ask the driver to derive the SQL type from the value
     * @throws SQLException when the value cannot render as the declared SQL type
     * @throws java.sql.SQLFeatureNotSupportedException for SQL types this driver cannot bind
     */
    static void requireRenderable(Object value, int targetSqlType) throws SQLException {
        if (value == null || targetSqlType == 0 || targetSqlType == Types.OTHER
                || targetSqlType == Types.JAVA_OBJECT) {
            return;
        }
        switch (targetSqlType) {
            case Types.BIT, Types.BOOLEAN -> require(value, value instanceof Boolean, targetSqlType, "Boolean");
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT -> {
                require(value, value instanceof Number, targetSqlType, "Number");
                requireIntegeral((Number) value, targetSqlType);
            }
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

    private static void requireIntegeral(Number value, int targetSqlType) throws SQLException {
        var exact = new BigDecimal(value.toString()).stripTrailingZeros();
        if (exact.scale() > 0) {
            throw new SQLException("Cannot bind " + name(targetSqlType) + " from the fractional value "
                    + exact, "22003");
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
