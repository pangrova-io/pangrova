/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.client.jdbc;

import org.pangrova.transport.client.schema.CanonicalTypeDeclarations;
import org.pangrova.transport.client.schema.ColumnDescriptor;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.Optional;
import java.util.UUID;

/**
 * The SQL type a bound parameter will reach the engine as, which is the answer {@code ParameterMetaData} owes.
 *
 * <p>This driver has no server-side prepare: it renders each parameter as a typed SQL literal whose form is
 * decided by the Java class of the bound value, or by the target type the caller declared when the value is
 * {@code null}. The declaration it composes is read back through
 * {@link CanonicalTypeDeclarations}, the same grammar that turns a result schema and a {@code DESCRIBE} row into a
 * column type, so the parameter surface cannot invent a fourth spelling of a type the engine already names.</p>
 *
 * <p>Two cases have no declaration to read, and both report the bound rather than a guess: a parameter that has
 * neither been bound nor given a target type is unknown, and a {@code null} array carries no element type.</p>
 */
final class JdbcParameterProjections {

    /** Fractional digits the driver's temporal literals carry, which is the storage the engine keeps. */
    private static final int RENDERED_TEMPORAL_SCALE = JdbcTemporalLiterals.MICROSECOND_SCALE;

    /** Largest DECIMAL precision this engine publishes; a wider value has no domain to be sent as. */
    private static final int MAX_DECIMAL_PRECISION = 38;

    private JdbcParameterProjections() {
    }

    /**
     * What the driver will send for one parameter.
     *
     * @param sqlType the JDBC code of the domain the literal is written in
     * @param typeName the canonical declaration of that domain, or {@code UNKNOWN} when nothing declares it
     * @param precision declared width, or 0 when the domain has none to report
     * @param scale declared fractional digits, or 0 when the domain has none to report
     */
    record Projection(int sqlType, String typeName, int precision, int scale) {

        boolean signed() {
            return JdbcColumnSemantics.isSigned(sqlType);
        }

        String className() {
            return JdbcColumnSemantics.className(sqlType, typeName);
        }
    }

    /** A parameter the driver has neither seen a value for nor been given a target type for. */
    static Projection undeclared() {
        return new Projection(Types.OTHER, "UNKNOWN", 0, 0);
    }

    /**
     * Resolves one parameter from its bound value, falling back to the target type declared for a {@code null}.
     *
     * @param bound the value in the binding map, {@code null} for a SQL null
     * @param declaredSqlType the {@link Types} code the caller passed, or 0 when it declared none
     * @param declaredWidth the {@code scaleOrLength} the caller passed, or 0 when it declared none
     */
    static Projection project(Object bound, int declaredSqlType, int declaredWidth) throws SQLException {
        if (bound instanceof JdbcTargetType.JdbcIntegerLiteral integer) {
            return describe(bound, integer.target().name());
        }
        if (bound != null) {
            return ofValue(bound);
        }
        return declaredSqlType == 0 ? undeclared() : ofDeclaredCode(declaredSqlType, declaredWidth);
    }

    /** The declaration the literal renderer writes for this class, read back as a column type. */
    private static Projection ofValue(Object bound) throws SQLException {
        if (bound instanceof JdbcArrayParameter array) {
            return describe(array, "ARRAY(" + array.element().sqlTypeName() + ")");
        }
        Class<?> type = bound.getClass();
        if (type == Boolean.class) return describe(bound, "BOOLEAN");
        if (type == Byte.class) return describe(bound, "TINYINT");
        if (type == Short.class) return describe(bound, "SMALLINT");
        if (type == Integer.class) return describe(bound, "INTEGER");
        if (type == Long.class) return describe(bound, "BIGINT");
        if (type == Float.class) return describe(bound, "FLOAT");
        if (type == Double.class) return describe(bound, "DOUBLE");
        if (type == BigDecimal.class) return describe(bound, decimal((BigDecimal) bound));
        if (type == BigInteger.class) return describe(bound, integer((BigInteger) bound));
        if (bound instanceof String) return describe(bound, "VARCHAR");
        if (bound instanceof byte[]) return describe(bound, "VARBINARY");
        if (type == UUID.class) return describe(bound, "UUID");
        if (type == LocalDate.class || type == java.sql.Date.class) return describe(bound, "DATE");
        if (type == LocalTime.class || type == java.sql.Time.class) {
            LocalTime time = type == LocalTime.class ? (LocalTime) bound : ((java.sql.Time) bound).toLocalTime();
            return describe(bound, "TIME(" + JdbcTemporalLiterals.declaredScale(time) + ")");
        }
        if (type == LocalDateTime.class || type == Timestamp.class) {
            LocalDateTime timestamp = type == LocalDateTime.class
                    ? (LocalDateTime) bound : ((Timestamp) bound).toLocalDateTime();
            return describe(bound, "TIMESTAMP(" + JdbcTemporalLiterals.declaredScale(timestamp) + ")");
        }
        if (type == Instant.class || type == OffsetDateTime.class || type == ZonedDateTime.class) {
            Instant instant = instant(bound);
            return describe(bound, "TIMESTAMP_TZ(" + JdbcTemporalLiterals.declaredScale(instant) + ")");
        }
        throw new SQLException("A parameter of class " + type.getName()
                + " has no SQL literal form in this driver; bind a value of an admitted class or declare a"
                + " target type with Types.OTHER semantics", "07006");
    }

    /** The domain a caller declared for a SQL null, with the width it declared when the domain has one. */
    private static Projection ofDeclaredCode(int sqlType, int declaredWidth) throws SQLException {
        Optional<String> root = CanonicalTypeDeclarations.declarationRoot(sqlType);
        if (root.isEmpty()) {
            return undeclared();
        }
        return switch (root.get()) {
            case "TIME" -> describe(null, "TIME(" + RENDERED_TEMPORAL_SCALE + ")");
            case "TIMESTAMP" -> describe(null, "TIMESTAMP(" + RENDERED_TEMPORAL_SCALE + ")");
            case "TIMESTAMP_TZ" -> describe(null, "TIMESTAMP_TZ(" + RENDERED_TEMPORAL_SCALE + ")");
            case "CHAR" -> declaredWidth > 0 ? describe(null, "CHAR(" + declaredWidth + ")")
                    : new Projection(Types.CHAR, "CHAR", 0, 0);
            case "BINARY" -> declaredWidth > 0 ? describe(null, "BINARY(" + declaredWidth + ")")
                    : new Projection(Types.BINARY, "BINARY", 0, 0);
            case "DECIMAL" -> new Projection(Types.DECIMAL, "DECIMAL", 0, 0);
            case "ARRAY" -> new Projection(Types.ARRAY, "ARRAY", 0, 0);
            default -> describe(null, root.get());
        };
    }

    /** The instant a zoned or naive-UTC parameter denotes, which is what the renderer writes. */
    private static Instant instant(Object bound) {
        if (bound instanceof Instant instant) {
            return instant;
        }
        return bound instanceof OffsetDateTime zoned ? zoned.toInstant() : ((ZonedDateTime) bound).toInstant();
    }

    /**
     * The decimal the renderer writes, which is the value's own digits: the engine's DECIMAL carries what the
     * literal says rather than a column's declared precision.
     */
    private static String decimal(BigDecimal value) throws SQLException {
        int scale = Math.max(value.scale(), 0);
        int precision = Math.max(value.precision(), scale + 1);
        if (precision > MAX_DECIMAL_PRECISION) {
            throw new SQLException("Decimal parameter needs precision " + precision
                    + ", beyond the DECIMAL(" + MAX_DECIMAL_PRECISION + ") this engine publishes",
                    "22003");
        }
        return "DECIMAL(" + precision + "," + scale + ")";
    }

    /** An integer that fits BIGINT is sent bare; a wider one is sent as the exact decimal the renderer writes. */
    private static String integer(BigInteger value) throws SQLException {
        if (value.bitLength() <= Long.SIZE - 1) {
            return "BIGINT";
        }
        return decimal(new BigDecimal(value));
    }

    private static Projection describe(Object ignored, String declaration) throws SQLException {
        try {
            ColumnDescriptor descriptor = CanonicalTypeDeclarations.describe("p", declaration);
            return new Projection(descriptor.sqlType(), descriptor.sqlTypeName(),
                    descriptor.precision(), descriptor.scale());
        } catch (IllegalArgumentException notPublished) {
            throw new SQLException(notPublished.getMessage(), "07006");
        }
    }
}
