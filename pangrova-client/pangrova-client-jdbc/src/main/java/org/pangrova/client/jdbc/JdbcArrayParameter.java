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

import org.pangrova.transport.client.schema.ColumnDescriptor;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.sql.Array;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.UUID;
import java.util.regex.Pattern;

/** Detached, recursively typed SQL ARRAY parameter bound through the ordinary JDBC scalar literal path. */
final class JdbcArrayParameter {
    private static final int MAX_DECIMAL_PRECISION = 38;

    /** JDBC codes that name an engine type whose authoritative code differs. */
    private static final Map<Integer, Set<Integer>> ALTERNATE_CODES = Map.of(
            Types.REAL, Set.of(Types.FLOAT), Types.DECIMAL, Set.of(Types.NUMERIC));
    private static final int NANOS_PER_MICROSECOND = 1_000;
    private static final Pattern DECIMAL_TYPE = Pattern.compile("(?:DECIMAL|NUMERIC)\\((\\d+),\\s*(\\d+)\\)");
    private final ColumnDescriptor element;
    private final List<Object> values;

    @FunctionalInterface
    interface LiteralWriter {
        String write(Object value) throws SQLException;
    }

    private JdbcArrayParameter(ColumnDescriptor element, List<Object> values) {
        this.element = element;
        this.values = values;
    }

    static Array createArray(String typeName, Object[] values) throws SQLException {
        ColumnDescriptor element = parseElement(typeName);
        return new ListSqlArray(element, normalizeArray(values, element));
    }

    static JdbcArrayParameter capture(Array array) throws SQLException {
        ColumnDescriptor element = parseElement(array.getBaseTypeName());
        if (!sameSqlType(array.getBaseType(), element.sqlType())) {
            throw new SQLException("ARRAY base type differs from its declaration", "07006");
        }
        return new JdbcArrayParameter(element, normalizeArray(array.getArray(), element));
    }

    /**
     * Reports whether a caller's JDBC code names the type its own declaration says.
     *
     * <p>The declared name is authoritative; the code only has to agree. Two engine types answer to a second
     * JDBC code: the 32-bit float FLOAT is {@code Types.REAL}, which callers may report as the legacy
     * {@code Types.FLOAT}, and DECIMAL is also spelled {@code Types.NUMERIC}.</p>
     */
    private static boolean sameSqlType(int actual, int declared) {
        return actual == declared || ALTERNATE_CODES.getOrDefault(declared, Set.of()).contains(actual);
    }

    String render(LiteralWriter literal) throws SQLException {
        return renderArray(values, element, literal);
    }

    private static String renderArray(List<?> values, ColumnDescriptor element, LiteralWriter literal)
            throws SQLException {
        String type = castType(element);
        if (values.isEmpty()) return "CAST(ARRAY[] AS ARRAY(" + type + "))";
        var result = new StringJoiner(",", "ARRAY[", "]");
        for (Object value : values) {
            if (value instanceof List<?> nested && element.arrayElement().isPresent()) {
                result.add(renderArray(nested, element.arrayElement().orElseThrow(), literal));
            } else {
                // Per-element typing avoids CHAR-width padding and preserves null element types.
                result.add("CAST(" + literal.write(value) + " AS " + type + ")");
            }
        }
        return result.toString();
    }

    private static String castType(ColumnDescriptor element) {
        if (element.arrayElement().isPresent()) {
            return "ARRAY(" + castType(element.arrayElement().orElseThrow()) + ")";
        }
        return element.sqlTypeName();
    }

    private static ColumnDescriptor parseElement(String typeName) throws SQLException {
        if (typeName == null) throw new SQLException("ARRAY element type is required", "07006");
        String name = typeName.trim().toUpperCase(Locale.ROOT);
        if (name.startsWith("ARRAY(") && name.endsWith(")")) {
            var child = parseElement(name.substring(6, name.length() - 1));
            return new ColumnDescriptor("item", Types.ARRAY, "ARRAY(" + child.sqlTypeName() + ")", 0, 0,
                    true, Optional.empty(), Optional.of(child));
        }
        var match = DECIMAL_TYPE.matcher(name);
        if (match.matches()) {
            try {
                int precision = Integer.parseInt(match.group(1));
                int scale = Integer.parseInt(match.group(2));
                if (precision <= 0 || precision > MAX_DECIMAL_PRECISION || scale < 0 || scale > precision) {
                    throw new IllegalArgumentException("Decimal precision or scale exceeds the SQL type domain");
                }
                return scalar(Types.DECIMAL, "DECIMAL(" + precision + "," + scale + ")", precision, scale);
            } catch (IllegalArgumentException failure) {
                throw new SQLException("Invalid ARRAY DECIMAL declaration", "07006", failure);
            }
        }
        return switch (name) {
            case "BOOLEAN" -> scalar(Types.BOOLEAN, name, 0, 0);
            case "TINYINT" -> scalar(Types.TINYINT, name, 0, 0);
            case "SMALLINT" -> scalar(Types.SMALLINT, name, 0, 0);
            case "INT", "INTEGER" -> scalar(Types.INTEGER, "INTEGER", 0, 0);
            case "BIGINT" -> scalar(Types.BIGINT, name, 0, 0);
            case "FLOAT", "REAL" -> scalar(Types.REAL, "FLOAT", 0, 0);
            case "DOUBLE", "DOUBLE PRECISION" -> scalar(Types.DOUBLE, "DOUBLE", 0, 0);
            case "DECIMAL", "NUMERIC" -> scalar(Types.DECIMAL,
                    "DECIMAL(" + MAX_DECIMAL_PRECISION + ",0)", MAX_DECIMAL_PRECISION, 0);
            case "VARCHAR", "STRING" -> scalar(Types.VARCHAR, "VARCHAR", 0, 0);
            case "VARBINARY" -> scalar(Types.VARBINARY, name, 0, 0);
            case "DATE" -> scalar(Types.DATE, name, 0, 0);
            case "TIME" -> scalar(Types.TIME, name, 0, 0);
            case "TIMESTAMP" -> scalar(Types.TIMESTAMP, name, 0, 0);
            case "UUID" -> scalar(Types.OTHER, name, 0, 0);
            default -> throw new SQLFeatureNotSupportedException("Unsupported ARRAY element type: " + typeName);
        };
    }

    private static ColumnDescriptor scalar(int type, String name, int precision, int scale) {
        return new ColumnDescriptor("item", type, name, precision, scale, true, Optional.empty(), Optional.empty());
    }

    private static List<Object> normalizeArray(Object array, ColumnDescriptor element) throws SQLException {
        if (array == null) throw new SQLException("ARRAY values are required", "07006");
        if (array instanceof List<?> list) {
            var result = new ArrayList<Object>(list.size());
            for (Object value : list) result.add(normalizeValue(value, element));
            return Collections.unmodifiableList(result);
        }
        if (!array.getClass().isArray()) throw new SQLException("Expected ARRAY values", "07006");
        int length = java.lang.reflect.Array.getLength(array);
        var result = new ArrayList<Object>(length);
        for (int i = 0; i < length; i++) {
            result.add(normalizeValue(java.lang.reflect.Array.get(array, i), element));
        }
        return Collections.unmodifiableList(result);
    }

    private static Object normalizeValue(Object value, ColumnDescriptor element) throws SQLException {
        if (value == null) return null;
        if (element.arrayElement().isPresent()) {
            if (value instanceof Array array) value = array.getArray();
            return normalizeArray(value, element.arrayElement().orElseThrow());
        }
        try {
            return switch (element.sqlType()) {
                case Types.BOOLEAN -> requireType(value, Boolean.class);
                case Types.TINYINT -> decimal(value).byteValueExact();
                case Types.SMALLINT -> decimal(value).shortValueExact();
                case Types.INTEGER -> decimal(value).intValueExact();
                case Types.BIGINT -> decimal(value).longValueExact();
                case Types.REAL -> finiteFloat(value);
                case Types.DOUBLE -> finiteDouble(value);
                case Types.DECIMAL -> exactDecimal(value, element);
                case Types.VARCHAR -> requireType(value, String.class);
                case Types.VARBINARY -> requireType(value, byte[].class).clone();
                case Types.DATE -> value instanceof Date date ? date.toLocalDate()
                        : requireType(value, LocalDate.class);
                case Types.TIME -> exactTime(value instanceof Time time ? time.toLocalTime()
                        : requireType(value, LocalTime.class));
                case Types.TIMESTAMP -> value instanceof Timestamp timestamp
                        ? timestamp.toLocalDateTime() : requireType(value, LocalDateTime.class);
                case Types.OTHER -> requireType(value, UUID.class);
                default -> throw new SQLFeatureNotSupportedException(
                        "Unsupported ARRAY element: " + element.typeName());
            };
        } catch (ArithmeticException failure) {
            throw new SQLException("ARRAY value exceeds the declared numeric type", "22003", failure);
        }
    }

    private static <T> T requireType(Object value, Class<T> type) throws SQLException {
        if (!type.isInstance(value)) {
            throw new SQLException("ARRAY value differs from declared " + type.getSimpleName(), "07006");
        }
        return type.cast(value);
    }

    private static LocalTime exactTime(LocalTime value) throws SQLException {
        if (value.getNano() % NANOS_PER_MICROSECOND != 0) {
            throw new SQLException("ARRAY temporal value requires exact microsecond precision", "22003");
        }
        return value;
    }

    private static BigDecimal decimal(Object value) throws SQLException {
        Class<?> type = value.getClass();
        if (type == BigDecimal.class) return (BigDecimal) value;
        if (type == BigInteger.class) return new BigDecimal((BigInteger) value);
        if (type == Byte.class || type == Short.class || type == Integer.class || type == Long.class) {
            return BigDecimal.valueOf(((Number) value).longValue());
        }
        throw new SQLException("ARRAY numeric value requires an exact integral or decimal Java type", "07006");
    }

    private static BigDecimal exactDecimal(Object value, ColumnDescriptor element) throws SQLException {
        BigDecimal result = decimal(value).setScale(element.scale(), RoundingMode.UNNECESSARY);
        if (result.precision() > element.precision()) throw new ArithmeticException("DECIMAL precision exceeded");
        return result;
    }

    private static float finiteFloat(Object value) throws SQLException {
        float result = (float) finiteDouble(value);
        if (!Float.isFinite(result)) throw new ArithmeticException("FLOAT range exceeded");
        return result;
    }

    private static double finiteDouble(Object value) throws SQLException {
        double result = value instanceof Float || value instanceof Double
                ? ((Number) value).doubleValue() : decimal(value).doubleValue();
        if (!Double.isFinite(result)) throw new ArithmeticException("DOUBLE range exceeded");
        return result;
    }
}
