package org.pangrova.streaming.format.debezium;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

/** Restores only explicitly declared Connect and Debezium decimal logical values. */
final class DebeziumLogicalDecimals {

    private static final String VARIABLE_SCALE_DECIMAL = "io.debezium.data.VariableScaleDecimal";

    private final Map<Integer, Schema> decimalSchemas = new HashMap<>();

    boolean recognizes(String name) {
        return Decimal.LOGICAL_NAME.equals(name) || VARIABLE_SCALE_DECIMAL.equals(name);
    }

    BigDecimal decode(JsonNode value, JsonNode schema, String name) throws IOException {
        if (Decimal.LOGICAL_NAME.equals(name)) {
            if (value.isNumber()) {
                return value.decimalValue();
            }
            return bytes(value, Integer.parseInt(schema.path("parameters").path(Decimal.SCALE_FIELD).asText()));
        }
        JsonNode scale = value.path("scale");
        if (!scale.isIntegralNumber() || !scale.canConvertToInt()) {
            throw new CdcRecordConversionException("Variable-scale decimal has no integer scale", null);
        }
        return bytes(value.path("value"), scale.intValue());
    }

    private BigDecimal bytes(JsonNode value, int scale) throws IOException {
        if (!value.isBinary() && !value.isTextual()) {
            throw new CdcRecordConversionException("Decimal logical value has no encoded bytes", null);
        }
        Schema schema = decimalSchemas.computeIfAbsent(scale, Decimal::schema);
        return Decimal.toLogical(schema, value.binaryValue());
    }
}
