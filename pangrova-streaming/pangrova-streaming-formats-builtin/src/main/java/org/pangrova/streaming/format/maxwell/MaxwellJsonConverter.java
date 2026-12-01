package org.pangrova.streaming.format.maxwell;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcDecodedRecord;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.format.json.SourceEventTime;
import java.util.Optional;
import java.util.List;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;
import org.pangrova.streaming.api.cdc.CdcRecordConverter;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.format.json.CdcRowParser;

import java.time.Instant;
import java.util.Locale;
import java.util.Map;

/**
 * Converts Maxwell JSON CDC messages into {@link CdcEnvelope}.
 *
 * <p>Expected payload structure:</p>
 * <pre>{@code
 * {
 *   "database": "mydb",
 *   "table": "users",
 *   "type": "insert" | "update" | "delete",
 *   "data": { "id": 1, "name": "Alice" },
 *   "old":  { "name": "Bob" },              // present for update only
 *   "ts": 1234567890
 * }
 * }</pre>
 *
 * <p>Maxwell emits one JSON message per row change. The {@code ts} field is
 * a Unix epoch in seconds (not milliseconds like Debezium).</p>
 *
 * <p>Stateless and thread-safe.</p>
 */
public final class MaxwellJsonConverter implements CdcRecordConverter {

    static final String FORMAT_ID = "maxwell-json";

    private final ObjectMapper objectMapper = JsonMapperFactory.create();

    @Override
    public String formatId() {
        return FORMAT_ID;
    }

    @Override
    public CdcDecodedRecord decode(SourceRecord record) {
        try {
            JsonNode root = objectMapper.readTree(record.value());
            return CdcDecodedRecord.data(List.of(buildEnvelope(root)));
        } catch (CdcRecordConversionException e) {
            throw e;
        } catch (Exception e) {
            throw new CdcRecordConversionException(
                    "Failed to parse Maxwell JSON message", e);
        }
    }

    private CdcEnvelope buildEnvelope(JsonNode root) {
        JsonNode typeNode = root.get("type");
        if (typeNode == null || typeNode.isNull()) {
            throw new CdcRecordConversionException(
                    "Maxwell JSON missing required 'type' field", null);
        }
        CdcOperation op = mapOp(typeNode.asText());

        String database = textOrEmpty(root, "database");
        String table = textOrEmpty(root, "table");
        String tableName = database.isEmpty() ? table : database + "." + table;

        CdcRow after = (op == CdcOperation.DELETE)
                ? null : CdcRowParser.requireRow(root.get("data"), "after");
        CdcRow before = switch (op) {
            case INSERT -> null;
            case DELETE -> CdcRowParser.requireRow(root.get("data"), "before");
            case UPDATE -> CdcRowParser.restoreBefore(after, root.get("old"));
        };

        Optional<Instant> eventTime = SourceEventTime.seconds(root.get("ts"));
        Map<String, String> sourceInfo = Map.of("database", database, "table", table);
        return new CdcEnvelope(op, tableName, before, after, eventTime, 0, sourceInfo);
    }

    private CdcOperation mapOp(String type) {
        return switch (type.toLowerCase(Locale.ROOT)) {
            case "insert" -> CdcOperation.INSERT;
            case "update" -> CdcOperation.UPDATE;
            case "delete" -> CdcOperation.DELETE;
            default -> throw new CdcRecordConversionException(
                    "Unknown Maxwell operation type: " + type, null);
        };
    }

    private static String textOrEmpty(JsonNode root, String field) {
        JsonNode node = root.get(field);
        return (node != null && !node.isNull()) ? node.asText() : "";
    }
}
