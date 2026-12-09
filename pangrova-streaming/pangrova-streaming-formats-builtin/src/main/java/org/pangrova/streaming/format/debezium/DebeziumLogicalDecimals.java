package org.pangrova.streaming.format.debezium;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.DecimalNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/** Restores only explicitly declared Connect/Debezium decimal logical types in row images. */
final class DebeziumLogicalDecimals {

    private static final String VARIABLE_SCALE_DECIMAL = "io.debezium.data.VariableScaleDecimal";

    private final Map<Integer, Schema> decimalSchemas = new HashMap<>();

    JsonNode row(JsonNode image, JsonNode envelopeSchema, String field) throws IOException {
        return normalize(image, fieldSchema(envelopeSchema, field));
    }

    private JsonNode normalize(JsonNode value, JsonNode schema) throws IOException {
        if (value == null || value.isNull() || schema == null) {
            return value;
        }
        String name = schema.path("name").asText("");
        if (Decimal.LOGICAL_NAME.equals(name)) {
            if (value.isNumber()) {
                return DecimalNode.valueOf(value.decimalValue());
            }
            return bytes(value, Integer.parseInt(schema.path("parameters").path(Decimal.SCALE_FIELD).asText()));
        }
        if (VARIABLE_SCALE_DECIMAL.equals(name)) {
            JsonNode scale = value.path("scale");
            if (!scale.isIntegralNumber() || !scale.canConvertToInt()) {
                throw new CdcRecordConversionException("Variable-scale decimal has no integer scale", null);
            }
            return bytes(value.path("value"), scale.intValue());
        }
        return switch (schema.path("type").asText("")) {
            case "struct" -> normalizeStruct(value, schema);
            case "array" -> normalizeArray(value, schema.path("items"));
            case "map" -> normalizeStringMap(value, schema);
            default -> value;
        };
    }

    private JsonNode bytes(JsonNode value, int scale) throws IOException {
        if (!value.isBinary() && !value.isTextual()) {
            throw new CdcRecordConversionException("Decimal logical value has no encoded bytes", null);
        }
        Schema schema = decimalSchemas.computeIfAbsent(scale, Decimal::schema);
        return DecimalNode.valueOf(Decimal.toLogical(schema, value.binaryValue()));
    }

    private JsonNode normalizeStruct(JsonNode value, JsonNode schema) throws IOException {
        if (value instanceof ObjectNode object) {
            for (JsonNode field : schema.path("fields")) {
                String fieldName = field.path("field").asText("");
                if (object.has(fieldName)) {
                    object.set(fieldName, normalize(object.get(fieldName), field));
                }
            }
        }
        return value;
    }

    private JsonNode normalizeArray(JsonNode value, JsonNode itemSchema) throws IOException {
        if (value instanceof ArrayNode array) {
            for (int index = 0; index < array.size(); index++) {
                array.set(index, normalize(array.get(index), itemSchema));
            }
        }
        return value;
    }

    private JsonNode normalizeStringMap(JsonNode value, JsonNode schema) throws IOException {
        if (value instanceof ObjectNode object && "string".equals(schema.path("keys").path("type").asText())) {
            var fields = object.fields();
            while (fields.hasNext()) {
                var entry = fields.next();
                entry.setValue(normalize(entry.getValue(), schema.path("values")));
            }
        }
        return value;
    }

    private static JsonNode fieldSchema(JsonNode parent, String fieldName) {
        if (parent != null) {
            for (JsonNode field : parent.path("fields")) {
                if (fieldName.equals(field.path("field").asText())) {
                    return field;
                }
            }
        }
        return null;
    }
}
