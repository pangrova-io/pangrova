package org.pangrova.streaming.format.debezium;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;
import org.pangrova.streaming.format.json.CdcRowParser;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Decodes source-declared logical columns while preserving every ordinary JSON row member. */
final class DebeziumLogicalRows {

    private final DebeziumLogicalDecimals decimals = new DebeziumLogicalDecimals();

    CdcRow decode(JsonNode image, JsonNode envelopeSchema, String field, boolean required) throws IOException {
        JsonNode schema = fieldSchema(envelopeSchema, field);
        if (schema == null || image == null || !image.isObject()) {
            return required ? CdcRowParser.requireRow(image, field) : CdcRowParser.toCdcRow(image);
        }
        return CdcRow.of(struct(image, schema));
    }

    private Object value(JsonNode value, JsonNode schema) throws IOException {
        if (value == null || value.isNull() || schema == null) {
            return CdcRowParser.decodeValue(value);
        }
        String name = schema.path("name").asText("");
        if (decimals.recognizes(name)) {
            return decimals.decode(value, schema, name);
        }
        Object temporal = DebeziumLogicalTemporal.decode(value, name);
        if (temporal != null) {
            return temporal;
        }
        if (name.isEmpty() && "bytes".equals(schema.path("type").asText())) {
            return binary(value);
        }
        return switch (schema.path("type").asText("")) {
            case "struct" -> value.isObject() ? struct(value, schema) : CdcRowParser.decodeValue(value);
            case "array" -> value.isArray() ? array(value, schema.path("items")) : CdcRowParser.decodeValue(value);
            case "map" -> value.isObject() && "string".equals(schema.path("keys").path("type").asText())
                ? stringMap(value, schema.path("values")) : CdcRowParser.decodeValue(value);
            default -> CdcRowParser.decodeValue(value);
        };
    }

    private static byte[] binary(JsonNode value) throws IOException {
        if (!value.isBinary() && !value.isTextual()) {
            throw new CdcRecordConversionException("Binary source column has no encoded bytes", null);
        }
        return value.binaryValue();
    }

    private Map<String, Object> struct(JsonNode object, JsonNode schema) throws IOException {
        Map<String, JsonNode> declarations = new HashMap<>();
        for (JsonNode field : schema.path("fields")) {
            declarations.put(field.path("field").asText(), field);
        }
        Map<String, Object> fields = new LinkedHashMap<>();
        var values = object.fields();
        while (values.hasNext()) {
            var entry = values.next();
            fields.put(entry.getKey(), value(entry.getValue(), declarations.get(entry.getKey())));
        }
        return Collections.unmodifiableMap(fields);
    }

    private List<Object> array(JsonNode values, JsonNode itemSchema) throws IOException {
        List<Object> elements = new ArrayList<>(values.size());
        for (JsonNode element : values) {
            elements.add(value(element, itemSchema));
        }
        return Collections.unmodifiableList(elements);
    }

    private Map<String, Object> stringMap(JsonNode object, JsonNode itemSchema) throws IOException {
        Map<String, Object> values = new LinkedHashMap<>();
        var fields = object.fields();
        while (fields.hasNext()) {
            var entry = fields.next();
            values.put(entry.getKey(), value(entry.getValue(), itemSchema));
        }
        return Collections.unmodifiableMap(values);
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
