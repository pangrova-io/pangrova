package org.pangrova.client.http;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.client.http.enums.QueryProfileSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Detached query audit and telemetry observation with an immutable, lossless diagnostic document. */
public final class QueryProfileSnapshot {
    private static final Set<String> FIELDS = Set.of("queryId", "sql", "success", "attempts",
            "timing", "memory", "telemetryAvailable", "executionGraph");
    private static final Set<String> TIMING_FIELDS = Set.of("totalWallMs", "totalCpuMs", "inputRows", "outputRows");
    private static final Set<String> MEMORY_FIELDS = Set.of("peakMemoryBytes", "spilledBytes", "inputBytes",
            "outputBytes", "shuffleReadBytes", "shuffleWriteBytes");

    private final String queryId;
    private final QueryProfileSource source;
    private final boolean success;
    private final boolean telemetryAvailable;
    private final Timing timing;
    private final Memory memory;
    private final List<Map<String, Object>> taskAttempts;
    private final Map<String, Object> document;

    QueryProfileSnapshot(JsonNode node, String expectedId, QueryProfileSource source) {
        requireFields(node, FIELDS);
        if (!node.get("queryId").isTextual() || !expectedId.equals(node.get("queryId").textValue())
                || !node.get("success").isBoolean() || !node.get("telemetryAvailable").isBoolean()
                || !node.get("attempts").isArray() || !optionalText(node.get("sql"))
                || !optionalObject(node.get("executionGraph"))) {
            throw invalid();
        }
        this.queryId = expectedId;
        this.source = Objects.requireNonNull(source);
        this.success = node.get("success").booleanValue();
        this.telemetryAvailable = node.get("telemetryAvailable").booleanValue();
        this.timing = parseTiming(node.get("timing"));
        this.memory = parseMemory(node.get("memory"));
        var attempts = new ArrayList<Map<String, Object>>();
        for (JsonNode attempt : node.get("attempts")) {
            if (!attempt.isObject()) throw invalid();
            attempts.add(immutableObject(attempt));
        }
        if (telemetryAvailable != !attempts.isEmpty()) {
            throw invalid();
        }
        this.taskAttempts = List.copyOf(attempts);
        var fields = new LinkedHashMap<String, Object>();
        node.properties().forEach(field -> fields.put(field.getKey(), "attempts".equals(field.getKey())
                ? taskAttempts : immutableValue(field.getValue())));
        this.document = Collections.unmodifiableMap(fields);
    }

    /** The exact observed query identity. */
    public String queryId() { return queryId; }

    /** The diagnostic source selected by the caller, not a result or route grant. */
    public QueryProfileSource source() { return source; }

    /** Whether the recorded audit outcome succeeded. */
    public boolean success() { return success; }

    /** Whether the server retained any measured task-attempt telemetry. */
    public boolean telemetryAvailable() { return telemetryAvailable; }

    /** Exact audit timing and row counters. */
    public Timing timing() { return timing; }

    /** Exact audit memory and I/O counters. */
    public Memory memory() { return memory; }

    /** The recorded attempts and their complete immutable diagnostics, in server order. */
    public List<Map<String, Object>> taskAttempts() { return taskAttempts; }

    /**
     * Returns all current diagnostic fields and nested counters without copying the profile.
     * The document is deeply immutable, preserves nulls, and represents every numeric counter as a long.
     * It may contain the submitting principal's SQL text; do not write it to shared logs.
     */
    public Map<String, Object> document() { return document; }

    /** Query audit timing; these values do not assert physical drain or wall time across parallel operators. */
    public record Timing(long totalWallMs, long totalCpuMs, long inputRows, long outputRows) {}

    /** Query audit memory and I/O counters in bytes. */
    public record Memory(long peakMemoryBytes, long spilledBytes, long inputBytes, long outputBytes,
            long shuffleReadBytes, long shuffleWriteBytes) {}

    private static Timing parseTiming(JsonNode node) {
        requireFields(node, TIMING_FIELDS);
        return new Timing(exactLong(node.get("totalWallMs")), exactLong(node.get("totalCpuMs")),
                exactLong(node.get("inputRows")), exactLong(node.get("outputRows")));
    }

    private static Memory parseMemory(JsonNode node) {
        requireFields(node, MEMORY_FIELDS);
        return new Memory(exactLong(node.get("peakMemoryBytes")), exactLong(node.get("spilledBytes")),
                exactLong(node.get("inputBytes")), exactLong(node.get("outputBytes")),
                exactLong(node.get("shuffleReadBytes")), exactLong(node.get("shuffleWriteBytes")));
    }

    private static boolean optionalText(JsonNode node) {
        return node.isNull() || node.isTextual();
    }

    private static boolean optionalObject(JsonNode node) {
        return node.isNull() || node.isObject();
    }

    private static long exactLong(JsonNode node) {
        if (!node.isIntegralNumber() || !node.canConvertToLong()) throw invalid();
        return node.longValue();
    }

    private static void requireFields(JsonNode node, Set<String> expected) {
        if (node == null || !node.isObject() || node.size() != expected.size()
                || !expected.stream().allMatch(node::has)) {
            throw invalid();
        }
    }

    private static Map<String, Object> immutableObject(JsonNode node) {
        var fields = new LinkedHashMap<String, Object>();
        node.properties().forEach(field -> fields.put(field.getKey(), immutableValue(field.getValue())));
        return Collections.unmodifiableMap(fields);
    }

    private static Object immutableValue(JsonNode node) {
        if (node.isNull()) return null;
        if (node.isTextual()) return node.textValue();
        if (node.isBoolean()) return node.booleanValue();
        if (node.isNumber()) return exactLong(node);
        if (node.isObject()) return immutableObject(node);
        if (node.isArray()) {
            var values = new ArrayList<>();
            node.forEach(value -> values.add(immutableValue(value)));
            return Collections.unmodifiableList(values);
        }
        throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid query profile structure");
    }
}
