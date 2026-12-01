package org.pangrova.client.http;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Application-confirmed current FILE byte progress, not a read grant or historical-retention receipt. */
public record FileRangeCheckpoint(FileVersion version, long start, long stop, long nextOffset) {
    public static final long MAX_WINDOW_BYTES = 64L * 1024 * 1024;
    private static final int CHECKPOINT_VERSION = 1;
    private static final int MAX_JSON_BYTES = 64 * 1024;
    private static final Set<String> TOP_FIELDS = Set.of("checkpoint_version", "file", "range", "next_offset");
    private static final Set<String> FILE_FIELDS = Set.of("location", "version", "size", "etag", "content_type");
    private static final Set<String> LOCATION_FIELDS = Set.of("kind", "catalog", "schema", "space", "path");
    private static final Set<String> RANGE_FIELDS = Set.of("start", "stop");

    public FileRangeCheckpoint {
        Objects.requireNonNull(version, "FILE checkpoint version");
        if (start < 0 || nextOffset < start || stop < nextOffset || stop > version.size()
                || (start == stop && version.size() != 0)) {
            throw invalid();
        }
    }

    /** Starts a caller-owned range without reading any bytes. */
    public static FileRangeCheckpoint begin(FileVersion version, long start, long stop) {
        return new FileRangeCheckpoint(version, start, stop, start);
    }

    /** Starts the full observed object's range without reading any bytes. */
    public static FileRangeCheckpoint begin(FileVersion version) {
        Objects.requireNonNull(version, "FILE checkpoint version");
        return begin(version, 0, version.size());
    }

    public boolean complete() {
        return nextOffset == stop;
    }

    /** Advance only application-confirmed contiguous bytes; receiving an HTTP byte does not confirm it. */
    public FileRangeCheckpoint advance(long consumedStart, long consumedStop) {
        if (consumedStart != nextOffset || consumedStop <= consumedStart || consumedStop > stop) throw invalid();
        return new FileRangeCheckpoint(version, start, stop, consumedStop);
    }

    /** One bounded half-open read plan. Completed checkpoints do not need I/O. */
    public Optional<Window> nextWindow(long maxBytes) {
        if (maxBytes < 1 || maxBytes > MAX_WINDOW_BYTES) throw invalid();
        if (complete()) return Optional.empty();
        return Optional.of(new Window(nextOffset, nextOffset + Math.min(maxBytes, stop - nextOffset)));
    }

    public record Window(long start, long stop) {
        public Window {
            if (start < 0 || stop <= start) throw invalid();
        }
    }

    /** Same versioned metadata checkpoint shape as the Python SDK; contains no URL, grant or credentials. */
    public String toJson() {
        var location = version.location();
        var space = location.space();
        var logical = new LinkedHashMap<String, Object>();
        logical.put("kind", space.kind().wireName());
        logical.put("catalog", space.catalog());
        logical.put("schema", space.schema());
        logical.put("space", space.name());
        logical.put("path", location.path());
        var file = new LinkedHashMap<String, Object>();
        file.put("location", logical);
        file.put("version", version.version());
        file.put("size", version.size());
        file.put("etag", version.etag());
        file.put("content_type", version.contentType());
        var payload = new LinkedHashMap<String, Object>();
        payload.put("checkpoint_version", CHECKPOINT_VERSION);
        payload.put("file", file);
        var range = new LinkedHashMap<String, Object>();
        range.put("start", start);
        range.put("stop", stop);
        payload.put("range", range);
        payload.put("next_offset", nextOffset);
        byte[] bytes = FileWire.json(payload);
        if (bytes.length > MAX_JSON_BYTES) throw invalid();
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /** Restores trusted application state from the single exact cross-client encoding. */
    public static FileRangeCheckpoint fromJson(String json) {
        if (json == null || json.length() > MAX_JSON_BYTES
                || json.codePoints().anyMatch(point ->
                point >= Character.MIN_SURROGATE && point <= Character.MAX_SURROGATE)) {
            throw invalid();
        }
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_JSON_BYTES) throw invalid();
        try {
            var root = JsonMapperFactory.create().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).reader()
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(bytes);
            requireFields(root, TOP_FIELDS);
            if (integer(root, "checkpoint_version") != CHECKPOINT_VERSION) throw invalid();
            JsonNode file = root.get("file");
            requireFields(file, FILE_FIELDS);
            JsonNode location = file.get("location");
            requireFields(location, LOCATION_FIELDS);
            JsonNode range = root.get("range");
            requireFields(range, RANGE_FIELDS);
            var space = new FileSpace(FileSpace.Kind.fromWire(text(location, "kind")),
                    text(location, "catalog"), text(location, "schema"), text(location, "space"));
            var version = new FileVersion(new FileLocation(space, text(location, "path")),
                    text(file, "version"), integer(file, "size"), optionalText(file, "etag"),
                    optionalText(file, "content_type"));
            return new FileRangeCheckpoint(version, integer(range, "start"), integer(range, "stop"),
                    integer(root, "next_offset"));
        } catch (IOException | IllegalArgumentException malformed) {
            throw invalid();
        }
    }

    private static void requireFields(JsonNode node, Set<String> expected) {
        if (node == null || !node.isObject()) throw invalid();
        var actual = new HashSet<String>();
        node.fieldNames().forEachRemaining(actual::add);
        if (!expected.equals(actual)) throw invalid();
    }

    private static String optionalText(JsonNode object, String key) {
        return object.get(key).isNull() ? null : text(object, key);
    }

    private static String text(JsonNode object, String key) {
        JsonNode value = object.get(key);
        if (!value.isTextual()) throw invalid();
        return value.textValue();
    }

    private static long integer(JsonNode object, String key) {
        JsonNode value = object.get(key);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) throw invalid();
        return value.longValue();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid FILE range checkpoint");
    }
}
