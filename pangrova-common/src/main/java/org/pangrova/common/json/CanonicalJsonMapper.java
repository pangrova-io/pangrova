package org.pangrova.common.json;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.type.LogicalType;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Canonical JSON serialization boundary shared by durable stores.
 *
 * <p>Delegates to {@link JsonMapperFactory} for configuration (JavaTimeModule,
 * ISO-8601 dates, lenient deserialization). Stores must use this boundary
 * instead of creating per-class ObjectMapper instances. The configured mapper
 * and its caches remain private and cannot be reconfigured by consumers.</p>
 */
public final class CanonicalJsonMapper {

    private static final ObjectMapper INSTANCE = JsonMapperFactory.create();
    private static final ObjectReader EXACT_READER = exactReader();

    private CanonicalJsonMapper() {}

    private static ObjectReader exactReader() {
        var mapper = INSTANCE.copy();
        mapper.coercionConfigFor(LogicalType.Textual)
                .setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.Integer, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.Float, CoercionAction.Fail);
        return mapper.reader().with(mapper.getDeserializationConfig()
                .without(MapperFeature.ALLOW_COERCION_OF_SCALARS)
                .without(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .with(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                .with(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
                .with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS));
    }

    /** Serializes a value using the fixed canonical configuration. */
    public static <T> String writeValueAsString(T value) throws JsonProcessingException {
        return INSTANCE.writeValueAsString(value);
    }

    /** Writes JSON using the standard unchecked I/O exception type. */
    public static String writeValueAsStringUnchecked(Object value) {
        try {
            return writeValueAsString(value);
        } catch (JsonProcessingException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    /** Serializes canonical bytes without exposing mutable configuration. */
    public static <T> byte[] writeValueAsBytes(T value) throws JsonProcessingException {
        return INSTANCE.writeValueAsBytes(value);
    }

    /** Reads typed bytes using the fixed configuration. */
    public static <T> T readValue(byte[] bytes, Class<T> type) throws IOException {
        return INSTANCE.readValue(bytes, type);
    }

    /** Reads a typed value from a JSON string using the fixed configuration. */
    public static <T> T readValue(String json, Class<T> type) throws JsonProcessingException {
        return INSTANCE.readValue(json, type);
    }

    /**
     * Reads a typed value without making the caller name Jackson's checked exception.
     *
     * <p>A contract module is allowed to serialize through this mapper without linking Jackson, and a checked
     * catch clause breaks that even when no caller ever invokes the method: the JVM verifier resolves an
     * exception handler's type while loading the class.</p>
     */
    public static <T> T readValueUnchecked(String json, Class<T> type) {
        try {
            return readValue(json, type);
        } catch (JsonProcessingException failure) {
            throw new IllegalArgumentException("Malformed canonical JSON", failure);
        }
    }

    /** Reads exact metadata without scalar coercion, absent fields or trailing JSON values. */
    public static <T> T readExactValueUnchecked(String json, Class<T> type) {
        try {
            T value = EXACT_READER.forType(type).readValue(json);
            if (value == null) throw new IllegalArgumentException("Exact metadata is absent");
            return value;
        } catch (JsonProcessingException failure) {
            throw new IllegalArgumentException("Malformed exact metadata JSON", failure);
        }
    }

    /** Reads generic values using the fixed configuration. */
    public static <T> T readValue(String json, TypeReference<T> type) throws JsonProcessingException {
        return INSTANCE.readValue(json, type);
    }

    /** Validates one complete JSON document without allocating a materialized tree or rewriting its bytes. */
    public static void requireJsonDocument(String json) {
        if (json == null) throw new IllegalArgumentException("JSON document is absent");
        try (var parser = INSTANCE.createParser(json)) {
            if (parser.nextToken() == null) {
                throw new IllegalArgumentException("JSON document is empty");
            }
            parser.skipChildren();
            if (parser.nextToken() != null) {
                throw new IllegalArgumentException("JSON document contains trailing values");
            }
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Malformed JSON document", malformed);
        }
    }

    /** Reads an independently owned tree. */
    public static JsonNode readTree(String json) throws JsonProcessingException {
        return INSTANCE.readTree(json);
    }

    /** Returns the textual fields of a JSON object, or empty for invalid input. */
    public static Optional<Map<String, String>> readObjectTextFields(String json) {
        if (json == null) {
            return Optional.empty();
        }
        try {
            JsonNode object = readTree(json);
            if (object == null || !object.isObject()) {
                return Optional.empty();
            }
            Map<String, String> fields = new HashMap<>();
            object.fields().forEachRemaining(entry -> {
                if (entry.getValue().isTextual()) {
                    fields.put(entry.getKey(), entry.getValue().textValue());
                }
            });
            return Optional.of(Map.copyOf(fields));
        } catch (JsonProcessingException malformed) {
            return Optional.empty();
        }
    }

    /** Creates a new independently owned object node. */
    public static ObjectNode createObjectNode() {
        return INSTANCE.createObjectNode();
    }

    /** Creates a new independently owned array node. */
    public static ArrayNode createArrayNode() {
        return INSTANCE.createArrayNode();
    }
}
