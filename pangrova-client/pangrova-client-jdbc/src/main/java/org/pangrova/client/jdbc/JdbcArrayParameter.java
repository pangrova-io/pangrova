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
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.UUID;

/** Detached, recursively typed SQL ARRAY parameter bound through the ordinary JDBC scalar literal path. */
final class JdbcArrayParameter {
    /**
     * The element domains an array can carry, which is what the value normalizer and the per-element cast
     * actually support rather than everything the declaration grammar can read. A zone-bearing timestamp,
     * CHAR or BINARY width, ROW, MAP, VECTOR and NULL_ONLY elements are refused here at declaration time
     * instead of after the caller has built its values.
     */
    private static final Set<Integer> CARRIED_ELEMENT_CODES = Set.of(Types.BOOLEAN, Types.TINYINT,
            Types.SMALLINT, Types.INTEGER, Types.BIGINT, Types.REAL, Types.DOUBLE, Types.DECIMAL,
            Types.VARCHAR, Types.VARBINARY, Types.DATE, Types.TIME, Types.TIMESTAMP, Types.ARRAY);

    /** DECIMAL is the engine's name for the domain JDBC also spells {@code Types.NUMERIC}. */
    private static final Map<Integer, Set<Integer>> ALTERNATE_CODES =
            Map.of(Types.DECIMAL, Set.of(Types.NUMERIC));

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
     * <p>The declared name is authoritative; the code only has to agree. One engine type answers to a second
     * JDBC code: DECIMAL is also spelled {@code Types.NUMERIC}. The 32-bit float is {@code Types.REAL} and
     * nothing else, because JDBC defines {@code Types.FLOAT} as double precision; reporting it here would make
     * the same code mean two widths depending on which surface asked.</p>
     */
    private static boolean sameSqlType(int actual, int declared) {
        return actual == declared || ALTERNATE_CODES.getOrDefault(declared, Set.of()).contains(actual);
    }

    /** The declared element type, which is what parameter metadata reports for this array. */
    ColumnDescriptor element() {
        return element;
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

    /**
     * Reads an element declaration through the grammar that reads every other engine declaration.
     *
     * <p>The array path used to keep its own table, which accepted spellings the engine never authors
     * ({@code STRING}, {@code INT}, {@code DOUBLE PRECISION}, {@code NUMERIC}) and defaulted a bare
     * {@code DECIMAL} to precision 38, so an element type could be declared a way no result column ever
     * reports. Nesting comes from the same recursive reader, which makes arrays of {@code ROW}, {@code MAP}
     * and {@code VECTOR} elements reachable too.</p>
     */
    private static ColumnDescriptor parseElement(String typeName) throws SQLException {
        if (typeName == null) throw new SQLException("ARRAY element type is required", "07006");
        ColumnDescriptor element;
        try {
            element = CanonicalTypeDeclarations.describe("item", typeName);
        } catch (IllegalArgumentException notPublished) {
            throw new SQLException("Unsupported ARRAY element type: " + typeName
                    + " — " + notPublished.getMessage(), "07006", notPublished);
        }
        // Types.OTHER stands for several declarations, so the name decides whether it is a carried UUID column.
        boolean carried = CARRIED_ELEMENT_CODES.contains(element.sqlType())
                || ("UUID".equals(element.sqlTypeName()) && element.sqlType() == Types.OTHER);
        if (!carried) {
            throw new SQLException("ARRAY of " + element.sqlTypeName()
                    + " has no element casting or normalization path in this driver", "0A000");
        }
        return element;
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
                case Types.TIMESTAMP -> exactTimestamp(value instanceof Timestamp timestamp
                        ? timestamp.toLocalDateTime() : requireType(value, LocalDateTime.class), element);
                case Types.TIME -> exactTime(value instanceof Time time ? time.toLocalTime()
                        : requireType(value, LocalTime.class));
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
        JdbcTemporalLiterals.declaredScale(value);
        return value;
    }

    /**
     * A timestamp element wider than its declaration would be cast into fewer digits than it carries, which is
     * a loss the caller declared away only by naming the nine-digit element {@code TIMESTAMP(9)}.
     */
    private static LocalDateTime exactTimestamp(LocalDateTime value, ColumnDescriptor element)
            throws SQLException {
        int declared = element.scale() > 0 ? element.scale() : JdbcTemporalLiterals.MICROSECOND_SCALE;
        if (JdbcTemporalLiterals.declaredScale(value) > declared) {
            throw new SQLException("ARRAY TIMESTAMP element value is finer than the declared element type",
                    "22003");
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
