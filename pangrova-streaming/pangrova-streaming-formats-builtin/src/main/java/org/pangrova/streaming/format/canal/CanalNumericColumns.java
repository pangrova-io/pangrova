package org.pangrova.streaming.format.canal;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.DecimalNode;
import com.fasterxml.jackson.databind.node.IntNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.LongNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import org.pangrova.streaming.api.exception.CdcRecordConversionException;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Types;
import java.util.Locale;
import java.util.Set;
import java.util.function.Function;

/**
 * Recovers numeric values in Canal FlatMessage's string-valued row images from
 * their source-declared JDBC types. Non-numeric source types remain text.
 */
final class CanalNumericColumns {

    private static final Set<String> MYSQL_NUMERIC_TYPES = Set.of("tinyint", "smallint", "mediumint",
            "int", "integer", "bigint", "decimal", "numeric", "float", "double", "real");

    private final JsonNode sqlTypes;
    private final JsonNode mysqlTypes;

    CanalNumericColumns(JsonNode root) {
        sqlTypes = root.path("sqlType");
        mysqlTypes = root.path("mysqlType");
    }

    JsonNode normalize(JsonNode row) {
        if (row == null || !row.isObject() || !sqlTypes.isObject()) {
            return row;
        }
        ObjectNode normalized = JsonNodeFactory.instance.objectNode();
        row.fields().forEachRemaining(entry ->
                normalized.set(entry.getKey(), normalizeValue(entry.getKey(), entry.getValue())));
        return normalized;
    }

    private JsonNode normalizeValue(String column, JsonNode value) {
        JsonNode sqlType = sqlTypes.path(column);
        if (!value.isTextual() || !sqlType.isIntegralNumber() || !isNumericSource(column)) {
            return value;
        }
        String text = value.textValue();
        return switch (sqlType.intValue()) {
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT ->
                integral(text, sqlType.intValue() == Types.BIGINT, column);
            case Types.DECIMAL, Types.NUMERIC, Types.REAL, Types.FLOAT, Types.DOUBLE ->
                DecimalNode.valueOf(decimal(text, column));
            default -> value;
        };
    }

    // Canal promotes unsigned numbers by value. In a multi-row message one
    // column-level code can describe rows with different numeric widths.
    private static JsonNode integral(String text, boolean preferLong, String column) {
        BigInteger number = parse(text, column, BigInteger::new);
        if (!preferLong && number.bitLength() <= Integer.SIZE - 1) {
            return IntNode.valueOf(number.intValueExact());
        }
        if (number.bitLength() <= Long.SIZE - 1) {
            return LongNode.valueOf(number.longValueExact());
        }
        return DecimalNode.valueOf(new BigDecimal(number));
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

    private boolean isNumericSource(String column) {
        JsonNode mysqlType = mysqlTypes.path(column);
        // Canal's MySQL 8 binlog metadata mode may lack the MySQL declaration.
        // In that case the explicit JDBC code still identifies the scalar type.
        if (mysqlType.isMissingNode() || mysqlType.isNull() || mysqlType.asText().isBlank()) {
            return true;
        }
        String type = mysqlType.asText().strip().toLowerCase(Locale.ROOT);
        int end = 0;
        while (end < type.length() && Character.isLetter(type.charAt(end))) {
            end++;
        }
        return MYSQL_NUMERIC_TYPES.contains(type.substring(0, end));
    }
}
