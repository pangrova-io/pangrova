package org.pangrova.streaming.format.debezium;

import com.fasterxml.jackson.core.JsonPointer;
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

    private final DebeziumFloatingValues floating;

    DebeziumLogicalRows(DebeziumFloatingValues floating) {
        this.floating = floating;
    }

    CdcRow decode(JsonNode image, JsonNode envelopeSchema, String field, boolean required, JsonPointer path)
            throws IOException {
        JsonNode schema = fieldSchema(envelopeSchema, field);
        if (schema == null || image == null || !image.isObject()) {
            return required ? CdcRowParser.requireRow(image, field) : CdcRowParser.toCdcRow(image);
        }
        return CdcRow.of(struct(image, schema, path));
    }

    private Object value(JsonNode value, JsonNode schema, JsonPointer path) throws IOException {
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
        return declaredValue(value, schema, name, path);
    }

    private Object declaredValue(JsonNode value, JsonNode schema, String name, JsonPointer path) throws IOException {
        return switch (schema.path("type").asText("")) {
            case "float" -> name.isEmpty() ? floating.asFloat(value, path) : CdcRowParser.decodeValue(value);
            case "double" -> name.isEmpty() ? floating.asDouble(value, path) : CdcRowParser.decodeValue(value);
            case "struct" -> value.isObject() ? struct(value, schema, path) : CdcRowParser.decodeValue(value);
            case "array" -> value.isArray()
                    ? array(value, schema.path("items"), path) : CdcRowParser.decodeValue(value);
            case "map" -> map(value, schema, path);
            default -> CdcRowParser.decodeValue(value);
        };
    }

    private static byte[] binary(JsonNode value) throws IOException {
        if (!value.isBinary() && !value.isTextual()) {
            throw new CdcRecordConversionException("Binary source column has no encoded bytes", null);
        }
        return value.binaryValue();
    }

    private Map<String, Object> struct(JsonNode object, JsonNode schema, JsonPointer path) throws IOException {
        Map<String, JsonNode> declarations = new HashMap<>();
        for (JsonNode field : schema.path("fields")) {
            declarations.put(field.path("field").asText(), field);
        }
        Map<String, Object> fields = new LinkedHashMap<>();
        var values = object.fields();
        while (values.hasNext()) {
            var entry = values.next();
            fields.put(entry.getKey(), value(entry.getValue(), declarations.get(entry.getKey()),
                    path.appendProperty(entry.getKey())));
        }
        return Collections.unmodifiableMap(fields);
    }

    private List<Object> array(JsonNode values, JsonNode itemSchema, JsonPointer path) throws IOException {
        List<Object> elements = new ArrayList<>(values.size());
        for (JsonNode element : values) {
            elements.add(value(element, itemSchema, path.appendIndex(elements.size())));
        }
        return Collections.unmodifiableList(elements);
    }

    private Object map(JsonNode value, JsonNode schema, JsonPointer path) throws IOException {
        JsonNode keySchema = schema.path("keys");
        JsonNode valueSchema = schema.path("values");
        if (value.isObject() && "string".equals(keySchema.path("type").asText())) {
            return stringMap(value, valueSchema, path);
        }
        // Kafka Connect JsonConverter uses [key,value] entries for non-string keys.
        if (value.isArray() && keySchema.isObject() && valueSchema.isObject()
                && !"string".equals(keySchema.path("type").asText())) {
            var entries = new LinkedHashMap<Object, Object>();
            for (int i = 0; i < value.size(); i++) {
                JsonNode entry = value.get(i);
                var entryPath = path.appendIndex(i);
                if (!entry.isArray() || entry.size() != 2) {
                    throw new CdcRecordConversionException("CDC typed map entry must contain its key and value", null);
                }
                Object key = value(entry.get(0), keySchema, entryPath.appendIndex(0));
                if (key == null || key instanceof byte[] || key instanceof List<?> || key instanceof Map<?, ?>) {
                    throw new CdcRecordConversionException("CDC typed map requires non-null scalar keys", null);
                }
                if (entries.containsKey(key)) {
                    throw new CdcRecordConversionException("CDC typed map has a repeated logical key", null);
                }
                entries.put(key, value(entry.get(1), valueSchema, entryPath.appendIndex(1)));
            }
            return Collections.unmodifiableMap(entries);
        }
        return CdcRowParser.decodeValue(value);
    }

    private Map<String, Object> stringMap(JsonNode object, JsonNode itemSchema, JsonPointer path) throws IOException {
        Map<String, Object> values = new LinkedHashMap<>();
        var fields = object.fields();
        while (fields.hasNext()) {
            var entry = fields.next();
            values.put(entry.getKey(), value(entry.getValue(), itemSchema, path.appendProperty(entry.getKey())));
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
