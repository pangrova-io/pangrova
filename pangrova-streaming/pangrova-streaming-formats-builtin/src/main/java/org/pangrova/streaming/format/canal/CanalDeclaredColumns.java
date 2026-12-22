package org.pangrova.streaming.format.canal;

import com.fasterxml.jackson.databind.JsonNode;

import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;
import org.pangrova.streaming.format.json.CdcRowParser;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * Recovers declared scalar values in Canal FlatMessage's string-valued row images.
 * Exact numeric types retain decimal values; REAL/DOUBLE recover their binary source values.
 * BIT recovers an unsigned integer; binary JDBC types recover the original Latin-1 bytes.
 * Explicit DATE/DATETIME declarations become neutral calendar values. MySQL TIMESTAMP and TIME
 * remain text because their source time-zone or signed duration domain is not a neutral wall time.
 */
final class CanalDeclaredColumns {

    private static final Set<String> MYSQL_NUMERIC_TYPES = Set.of("tinyint", "smallint", "mediumint",
            "int", "integer", "bigint", "decimal", "numeric", "float", "double", "real");
    private static final Set<String> MYSQL_FLOATING_TYPES = Set.of("float", "double", "real");
    private static final Set<String> MYSQL_BINARY_TYPES = Set.of(
            "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob");

    private static final int DATE_TIME_SEPARATOR = 10;
    private static final float NEGATIVE_FLOAT_ZERO = -0.0f;
    private static final double NEGATIVE_DOUBLE_ZERO = -0.0d;

    private final JsonNode sqlTypes;
    private final JsonNode mysqlTypes;

    CanalDeclaredColumns(JsonNode root) {
        sqlTypes = root.path("sqlType");
        mysqlTypes = root.path("mysqlType");
    }

    CdcRow requireRow(JsonNode row, String side) {
        if (row == null || !row.isObject() || !sqlTypes.isObject()) {
            return CdcRowParser.requireRow(row, side);
        }
        // Preserve typed values directly, without constructing and decoding an intermediate JSON tree.
        Map<String, Object> columns = new LinkedHashMap<>();
        row.fields().forEachRemaining(entry ->
                columns.put(entry.getKey(), decodeValue(entry.getKey(), entry.getValue())));
        return CdcRow.of(columns);
    }

    private Object decodeValue(String column, JsonNode value) {
        JsonNode sqlType = sqlTypes.path(column);
        if (!value.isTextual() || !sqlType.isIntegralNumber()) {
            return CdcRowParser.decodeValue(value);
        }
        String text = value.textValue();
        String sourceType = sourceType(column);
        int jdbcType = sqlType.intValue();
        if (isBinaryJdbcType(jdbcType) && (sourceType.isEmpty() || MYSQL_BINARY_TYPES.contains(sourceType))) {
            return binary(text, column);
        }
        if (jdbcType == Types.BIT && (sourceType.isEmpty() || "bit".equals(sourceType))) {
            return bit(text, column);
        }
        if (jdbcType == Types.DATE && (sourceType.isEmpty() || "date".equals(sourceType))) {
            return calendarDate(text, column);
        }
        // JDBC TIMESTAMP alone cannot distinguish MySQL DATETIME from MySQL's zoned instant.
        if (jdbcType == Types.TIMESTAMP && "datetime".equals(sourceType)) {
            return calendarDateTime(text, column);
        }
        return decodeNumericValue(column, value, sourceType, jdbcType);
    }

    private static Object decodeNumericValue(String column, JsonNode value, String sourceType, int jdbcType) {
        if (!sourceType.isEmpty() && !MYSQL_NUMERIC_TYPES.contains(sourceType)) {
            return CdcRowParser.decodeValue(value);
        }
        String text = value.textValue();
        return switch (jdbcType) {
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT ->
                integral(text, jdbcType == Types.BIGINT, column);
            case Types.REAL -> floatingDeclaration(sourceType) ? real(text, column) : decimal(text, column);
            case Types.DOUBLE -> floatingDeclaration(sourceType) ? binaryDouble(text, column) : decimal(text, column);
            case Types.DECIMAL, Types.NUMERIC, Types.FLOAT -> decimal(text, column);
            default -> CdcRowParser.decodeValue(value);
        };
    }

    private static LocalDate calendarDate(String text, String column) {
        try {
            return LocalDate.parse(text);
        } catch (DateTimeParseException unrepresentable) {
            throw new CdcRecordConversionException(
                    "Canal DATE has no representable calendar value in " + column, unrepresentable);
        }
    }

    private static LocalDateTime calendarDateTime(String text, String column) {
        // RowsLogBuffer emits the date and time separated by a space, including optional microseconds.
        String iso = text.length() > DATE_TIME_SEPARATOR && text.charAt(DATE_TIME_SEPARATOR) == ' '
                ? text.substring(0, DATE_TIME_SEPARATOR) + 'T' + text.substring(DATE_TIME_SEPARATOR + 1) : text;
        try {
            return LocalDateTime.parse(iso);
        } catch (DateTimeParseException unrepresentable) {
            throw new CdcRecordConversionException(
                    "Canal DATETIME has no representable calendar value in " + column, unrepresentable);
        }
    }

    private static boolean isBinaryJdbcType(int type) {
        return type == Types.BINARY || type == Types.VARBINARY || type == Types.LONGVARBINARY || type == Types.BLOB;
    }

    // Canal's LogEventConvert uses ISO-8859-1 for non-text binary binlog columns.
    // Reverse that exact producer encoding rather than treating the JSON string as UTF-8 bytes.
    private static byte[] binary(String text, String column) {
        try {
            var encoded = StandardCharsets.ISO_8859_1.newEncoder().encode(CharBuffer.wrap(text));
            byte[] bytes = new byte[encoded.remaining()];
            encoded.get(bytes);
            return bytes;
        } catch (CharacterCodingException unrepresentable) {
            throw new CdcRecordConversionException(
                    "Canal declared column " + column + " as binary but its text is not Latin-1", unrepresentable);
        }
    }

    // Canal promotes unsigned numbers by value. In a multi-row message one
    // column-level code can describe rows with different numeric widths.
    private static Object integral(String text, boolean preferLong, String column) {
        return integralValue(parse(text, column, BigInteger::new), preferLong);
    }

    // Canal 1.1.8 reads BIT as an unsigned integer, including BIT(1).
    // The eight-byte domain can exceed a signed Java long.
    private static Object bit(String text, String column) {
        BigInteger number = parse(text, column, BigInteger::new);
        if (number.signum() < 0 || number.bitLength() > Long.SIZE) {
            throw new CdcRecordConversionException(
                    "Canal BIT is outside its unsigned 64-bit domain in " + column, null);
        }
        return integralValue(number, false);
    }

    private static Object integralValue(BigInteger number, boolean preferLong) {
        if (!preferLong && number.bitLength() <= Integer.SIZE - 1) {
            return number.intValueExact();
        }
        if (number.bitLength() <= Long.SIZE - 1) {
            return number.longValueExact();
        }
        return new BigDecimal(number);
    }

    private static boolean floatingDeclaration(String sourceType) {
        return sourceType.isEmpty() || MYSQL_FLOATING_TYPES.contains(sourceType);
    }

    // Canal 1.1.8 RowsLogBuffer emits REAL for its 32-bit binary FLOAT and
    // DOUBLE for its 64-bit binary DOUBLE. LogEventConvert writes each number's
    // round-trippable string. JDBC FLOAT alone does not declare a physical width.
    private static Float real(String text, String column) {
        float value = decimal(text, column).floatValue();
        if (!Float.isFinite(value)) {
            throw new CdcRecordConversionException("Canal REAL is not finite in " + column, null);
        }
        return value == 0 && text.startsWith("-") ? NEGATIVE_FLOAT_ZERO : value;
    }

    private static Double binaryDouble(String text, String column) {
        double value = decimal(text, column).doubleValue();
        if (!Double.isFinite(value)) {
            throw new CdcRecordConversionException("Canal DOUBLE is not finite in " + column, null);
        }
        return value == 0 && text.startsWith("-") ? NEGATIVE_DOUBLE_ZERO : value;
    }

    private static BigDecimal decimal(String text, String column) {
        return parse(text, column, BigDecimal::new);
    }

    // The message parsed and its shape is valid; only this column contradicts its declared
    // numeric type, so the failure names the column instead of blaming the whole record.
    private static <T> T parse(String text, String column, Function<String, T> parser) {
        try {
            return parser.apply(text);
        } catch (NumberFormatException notNumeric) {
            throw new CdcRecordConversionException(
                    "Canal declared column " + column + " as numeric but its value is not: " + text,
                    notNumeric);
        }
    }

    private String sourceType(String column) {
        JsonNode mysqlType = mysqlTypes.path(column);
        // Canal's MySQL 8 binlog metadata mode may lack the MySQL declaration.
        // The empty name allows the explicit JDBC code to identify unambiguous scalar types.
        if (mysqlType.isMissingNode() || mysqlType.isNull() || mysqlType.asText().isBlank()) {
            return "";
        }
        String type = mysqlType.asText().strip().toLowerCase(Locale.ROOT);
        int end = 0;
        while (end < type.length() && Character.isLetter(type.charAt(end))) {
            end++;
        }
        return type.substring(0, end);
    }
}
