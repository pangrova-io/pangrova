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
        // Debezium Bits explicitly declares a bytes schema and a bit-set length.
        // Retain its encoded bytes, including an empty set; unknown named logical
        // byte representations must not be interpreted as ordinary binary.
        if ("bytes".equals(schema.path("type").asText())
                && (name.isEmpty() || "io.debezium.data.Bits".equals(name))) {
            return binary(value);
        }
        return switch (schema.path("type").asText("")) {
            case "struct" -> value.isObject() ? struct(value, schema) : CdcRowParser.decodeValue(value);
            case "array" -> value.isArray() ? array(value, schema.path("items")) : CdcRowParser.decodeValue(value);
            case "map" -> map(value, schema);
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

    private Object map(JsonNode value, JsonNode schema) throws IOException {
        JsonNode keySchema = schema.path("keys");
        JsonNode valueSchema = schema.path("values");
        if (value.isObject() && "string".equals(keySchema.path("type").asText())) {
            return stringMap(value, valueSchema);
        }
        // Kafka Connect JsonConverter uses [key,value] entries for non-string keys.
        if (value.isArray() && keySchema.isObject() && valueSchema.isObject()
                && !"string".equals(keySchema.path("type").asText())) {
            var entries = new LinkedHashMap<Object, Object>();
            for (JsonNode entry : value) {
                if (!entry.isArray() || entry.size() != 2) {
                    throw new CdcRecordConversionException("CDC typed map entry must contain its key and value", null);
                }
                Object key = value(entry.get(0), keySchema);
                if (key == null || key instanceof byte[] || key instanceof List<?> || key instanceof Map<?, ?>) {
                    throw new CdcRecordConversionException("CDC typed map requires non-null scalar keys", null);
                }
                if (entries.containsKey(key)) {
                    throw new CdcRecordConversionException("CDC typed map has a repeated logical key", null);
                }
                entries.put(key, value(entry.get(1), valueSchema));
            }
            return Collections.unmodifiableMap(entries);
        }
        return CdcRowParser.decodeValue(value);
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
