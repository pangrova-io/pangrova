package org.pangrova.client.http.file;

import org.pangrova.client.http.enums.FileSpaceKind;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** Strict local persisted receipt codec shared by FILE checkpoints and multipart state. */
final class FileReceiptJson {
    private static final Set<String> VERSION_FIELDS = Set.of("location", "version", "size", "etag", "content_type");
    private static final Set<String> LOCATION_FIELDS = Set.of("kind", "catalog", "schema", "space", "path");

    private FileReceiptJson() {}

    static String encode(Map<String, Object> value, int maxBytes) {
        byte[] bytes;
        try {
            bytes = JsonMapperFactory.writer().writeValueAsBytes(value);
        } catch (IOException failure) {
            throw new IllegalArgumentException("Could not encode FILE request");
        }
        if (bytes.length > maxBytes) throw invalid();
        return new String(bytes, StandardCharsets.UTF_8);
    }

    static JsonNode decode(String json, int maxBytes) {
        if (json == null || json.length() > maxBytes || json.codePoints().anyMatch(point ->
                point >= Character.MIN_SURROGATE && point <= Character.MAX_SURROGATE)) {
            throw invalid();
        }
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > maxBytes) throw invalid();
        try {
            return JsonMapperFactory.create().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).reader()
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(bytes);
        } catch (IOException malformed) {
            throw invalid();
        }
    }

    static Map<String, Object> location(FileLocation location) {
        var space = location.space();
        var payload = new LinkedHashMap<String, Object>();
        payload.put("kind", space.kind().wireName());
        payload.put("catalog", space.catalog());
        payload.put("schema", space.schema());
        payload.put("space", space.name());
        payload.put("path", location.path());
        return payload;
    }

    static FileLocation location(JsonNode value) {
        requireFields(value, LOCATION_FIELDS);
        return new FileLocation(new FileSpace(FileSpaceKind.fromWire(text(value, "kind")),
                text(value, "catalog"), text(value, "schema"), text(value, "space")), text(value, "path"));
    }

    static Map<String, Object> version(FileVersion version) {
        var payload = new LinkedHashMap<String, Object>();
        payload.put("location", location(version.location()));
        payload.put("version", version.version());
        payload.put("size", version.size());
        payload.put("etag", version.etag());
        payload.put("content_type", version.contentType());
        return payload;
    }

    static FileVersion version(JsonNode value) {
        requireFields(value, VERSION_FIELDS);
        return new FileVersion(location(value.get("location")), text(value, "version"), integer(value, "size"),
                optionalText(value, "etag"), optionalText(value, "content_type"));
    }

    static void requireFields(JsonNode node, Set<String> expected) {
        if (node == null || !node.isObject()) throw invalid();
        var actual = new HashSet<String>();
        node.fieldNames().forEachRemaining(actual::add);
        if (!expected.equals(actual)) throw invalid();
    }

    static String optionalText(JsonNode object, String key) {
        return object.get(key).isNull() ? null : text(object, key);
    }

    static String text(JsonNode object, String key) {
        JsonNode value = object.get(key);
        if (value == null || !value.isTextual()) throw invalid();
        return value.textValue();
    }

    static long integer(JsonNode object, String key) {
        JsonNode value = object.get(key);
        if (value == null || !value.isIntegralNumber() || !value.canConvertToLong()) throw invalid();
        return value.longValue();
    }

    static boolean bool(JsonNode object, String key) {
        JsonNode value = object.get(key);
        if (value == null || !value.isBoolean()) throw invalid();
        return value.booleanValue();
    }

    static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid persisted FILE receipt");
    }
}
