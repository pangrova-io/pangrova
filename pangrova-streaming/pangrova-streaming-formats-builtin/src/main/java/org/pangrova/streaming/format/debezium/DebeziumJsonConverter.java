package org.pangrova.streaming.format.debezium;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence;
import org.pangrova.streaming.api.cdc.CdcSourceImageSchema;
import org.pangrova.streaming.api.cdc.CdcDecodedRecord;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.format.json.SourceEventTime;
import java.util.Optional;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;
import org.pangrova.streaming.api.cdc.CdcRecordConverter;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.format.json.CdcRowParser;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Converts Debezium JSON CDC messages into {@link CdcEnvelope}.
 *
 * <p>Expected payload structure (with or without outer {@code payload} wrapper):</p>
 * <pre>{@code
 * {
 *   "before": { ... },
 *   "after":  { ... },
 *   "source": { "db": "...", "table": "...", "version": "...", ... },
 *   "op": "c" | "u" | "d" | "r",
 *   "ts_ms": 1234567890
 * }
 * }</pre>
 *
 * <p>Delegates row parsing to {@link CdcRowParser}.
 * Stateless and thread-safe.</p>
 */
public final class DebeziumJsonConverter implements CdcRecordConverter {

    static final String FORMAT_ID = "debezium-json";

    private final ObjectMapper objectMapper = CdcRowParser.newMapper();

    @Override
    public String formatId() {
        return FORMAT_ID;
    }

    @Override
    public CdcDeclaredSourceEvidence observeDeclaredSourceEvidence(SourceRecord record) {
        return DebeziumDeclaredSourceEvidence.observe(objectMapper, record);
    }

    @Override
    public Optional<CdcDeclaredSourceEvidence.TransportKey> observeDeclaredTransportKey(SourceRecord record) {
        return DebeziumDeclaredSourceEvidence.transportKey(objectMapper, record.key());
    }

    @Override
    public Optional<CdcSourceImageSchema> observeImageSchema(SourceRecord record) {
        return DebeziumSourceImageSchema.observe(objectMapper, record);
    }

    @Override
    public CdcDecodedRecord decode(SourceRecord record) {
        if (record.value() == null) {
            if (record.key() == null) {
                throw new CdcRecordConversionException("Debezium tombstone requires a source key", null);
            }
            return CdcDecodedRecord.tombstone();
        }
        try {
            JsonNode root = objectMapper.readTree(record.value());
            boolean wrapped = root.has("payload");
            JsonNode body = wrapped ? root.get("payload") : root;
            var floating = new DebeziumFloatingValues(objectMapper.getFactory(), record.value());
            var path = wrapped ? JsonPointer.compile("/payload") : JsonPointer.empty();
            return CdcDecodedRecord.data(List.of(buildEnvelope(body, wrapped ? root.get("schema") : null,
                    floating, path)));
        } catch (CdcRecordConversionException e) {
            throw e;
        } catch (Exception e) {
            throw new CdcRecordConversionException(
                    "Failed to parse Debezium JSON message", e);
        }
    }

    private CdcEnvelope buildEnvelope(JsonNode body, JsonNode schema,
            DebeziumFloatingValues floating, JsonPointer path) throws IOException {
        JsonNode opNode = body.get("op");
        if (opNode == null || opNode.isNull()) {
            throw new CdcRecordConversionException(
                    "Debezium JSON missing required 'op' field", null);
        }
        CdcOperation op = mapOp(opNode.asText());
        DebeziumLogicalRows rows = new DebeziumLogicalRows(floating);
        CdcRow before = rows.decode(body.get("before"), schema, "before", op != CdcOperation.INSERT,
                path.appendProperty("before"));
        CdcRow after = rows.decode(body.get("after"), schema, "after", op != CdcOperation.DELETE,
                path.appendProperty("after"));

        // The envelope's own timestamp is connector processing time, not database event time.
        Optional<Instant> eventTime = "r".equals(opNode.asText()) ? Optional.empty()
                : SourceEventTime.milliseconds(body.path("source").get("ts_ms"));

        String tableName = extractTableName(body);
        int schemaVersion = extractSchemaVersion(body);
        Map<String, String> sourceInfo = extractSourceInfo(body);

        return new CdcEnvelope(op, tableName, before, after,
                eventTime, schemaVersion, sourceInfo);
    }

    private CdcOperation mapOp(String op) {
        return switch (op) {
            case "c", "r" -> CdcOperation.INSERT;
            case "u" -> CdcOperation.UPDATE;
            case "d" -> CdcOperation.DELETE;
            default -> throw new CdcRecordConversionException(
                    "Unknown Debezium op: " + op, null);
        };
    }

    private String extractTableName(JsonNode body) {
        JsonNode source = body.get("source");
        if (source == null) {
            return "unknown";
        }
        String db = source.has("db") ? source.get("db").asText() : "";
        String table = source.has("table") ? source.get("table").asText() : "unknown";
        return db.isEmpty() ? table : db + "." + table;
    }

    private Map<String, String> extractSourceInfo(JsonNode body) {
        JsonNode source = body.get("source");
        if (source == null) {
            return Map.of();
        }
        Map<String, String> info = new LinkedHashMap<>();
        source.fields().forEachRemaining(
                e -> info.put(e.getKey(), e.getValue().asText()));
        return Map.copyOf(info);
    }

    /**
     * Extracts schema version from a Debezium-style payload.
     *
     * <p>Strategy: prefer {@code source.struct_version} (explicit schema version).
     * Fall back to a stable hash of sorted field names from {@code after} or {@code before}.</p>
     *
     * <p>Note: {@code source.version} is the Debezium <em>connector</em> version
     * (e.g., "2.4.0"), NOT the schema version. Parsing it as int always fails.</p>
     *
     * @param payload the Debezium payload node
     * @return schema version integer (0 if undetermined)
     */
    private static int extractSchemaVersion(JsonNode payload) {
        int structVersion = tryExtractStructVersion(payload);
        if (structVersion >= 0) {
            return structVersion;
        }
        return computeFieldNameHash(payload);
    }

    private static int tryExtractStructVersion(JsonNode payload) {
        JsonNode source = payload.get("source");
        if (source != null && source.has("struct_version")) {
            try {
                return Integer.parseInt(source.get("struct_version").asText());
            } catch (NumberFormatException ignored) {
                // fall through to field name hash
            }
        }
        return -1;
    }

    private static int computeFieldNameHash(JsonNode payload) {
        JsonNode fields = payload.get("after");
        if (fields == null || fields.isNull()) {
            fields = payload.get("before");
        }
        if (fields != null && fields.isObject()) {
            List<String> names = new ArrayList<>();
            fields.fieldNames().forEachRemaining(names::add);
            Collections.sort(names);
            return names.hashCode();
        }
        return 0;
    }
}
