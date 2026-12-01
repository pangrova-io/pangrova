package org.pangrova.client.http;

import com.fasterxml.jackson.databind.JsonNode;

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
        var logical = FileReceiptJson.location(version.location());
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
        return FileReceiptJson.encode(payload, MAX_JSON_BYTES);
    }

    /** Restores trusted application state from the single exact cross-client encoding. */
    public static FileRangeCheckpoint fromJson(String json) {
        try {
            var root = FileReceiptJson.decode(json, MAX_JSON_BYTES);
            FileReceiptJson.requireFields(root, TOP_FIELDS);
            if (FileReceiptJson.integer(root, "checkpoint_version") != CHECKPOINT_VERSION) throw invalid();
            JsonNode file = root.get("file");
            FileReceiptJson.requireFields(file, FILE_FIELDS);
            JsonNode range = root.get("range");
            FileReceiptJson.requireFields(range, RANGE_FIELDS);
            var version = new FileVersion(FileReceiptJson.location(file.get("location")),
                    FileReceiptJson.text(file, "version"), FileReceiptJson.integer(file, "size"),
                    FileReceiptJson.optionalText(file, "etag"), FileReceiptJson.optionalText(file, "content_type"));
            return new FileRangeCheckpoint(version, FileReceiptJson.integer(range, "start"),
                    FileReceiptJson.integer(range, "stop"), FileReceiptJson.integer(root, "next_offset"));
        } catch (IllegalArgumentException malformed) {
            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid FILE range checkpoint");
    }
}
