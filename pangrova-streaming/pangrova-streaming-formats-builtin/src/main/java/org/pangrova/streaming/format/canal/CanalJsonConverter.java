package org.pangrova.streaming.format.canal;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcDecodedRecord;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.format.json.SourceEventTime;
import java.util.Optional;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;
import org.pangrova.streaming.api.cdc.CdcRecordConverter;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.format.json.CdcRowParser;

import java.time.Instant;
import java.util.Locale;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Converts Canal JSON CDC messages into {@link CdcEnvelope}.
 *
 * <p>Expected payload structure:</p>
 * <pre>{@code
 * {
 *   "data": [ { "id": "1", "name": "Alice" } ],
 *   "old":  [ { "id": "1", "name": "Bob" } ],   // present for UPDATE/DELETE
 *   "sqlType": {"id": 4, "name": 12},
 *   "mysqlType": {"id": "int", "name": "varchar(32)"},
 *   "type": "INSERT" | "UPDATE" | "DELETE",
 *   "database": "mydb",
 *   "table": "users",
 *   "ts": 1234567890000
 * }
 * }</pre>
 *
 * <p>Canal emits one JSON message per DML statement, with {@code data} containing
 * all affected rows. Each row produces a separate {@link CdcEnvelope}, and the exact source record
 * succeeds only when all rows decode.</p>
 *
 * <p>Stateless and thread-safe.</p>
 */
public final class CanalJsonConverter implements CdcRecordConverter {

    static final String FORMAT_ID = "canal-json";

    private final ObjectMapper objectMapper = CdcRowParser.newMapper();

    @Override
    public String formatId() {
        return FORMAT_ID;
    }

    @Override
    public CdcDecodedRecord decode(SourceRecord record) {
        try {
            JsonNode root = objectMapper.readTree(record.value());
            return CdcDecodedRecord.data(buildAllEnvelopes(root));
        } catch (CdcRecordConversionException e) {
            throw e;
        } catch (Exception e) {
            throw new CdcRecordConversionException(
                    "Failed to parse Canal JSON message", e);
        }
    }

    private List<CdcEnvelope> buildAllEnvelopes(JsonNode root) {
        CdcOperation op = requireOp(root);
        JsonNode dataArray = requireDataArray(root);
        JsonNode oldArray = root.get("old");
        if (root.path("isDdl").asBoolean(false)
                || (op == CdcOperation.UPDATE
                    && (oldArray == null || !oldArray.isArray() || oldArray.size() != dataArray.size()))) {
            throw new CdcRecordConversionException("Unsupported Canal DDL or mismatched old row array", null);
        }
        String tableName = resolveTableName(root);
        Optional<Instant> eventTime = SourceEventTime.milliseconds(root.get("es"));
        Map<String, String> sourceInfo = Map.of(
                "database", textOrEmpty(root, "database"),
                "table", textOrEmpty(root, "table"));
        return buildEnvelopeList(dataArray, oldArray, op, tableName, eventTime, sourceInfo,
                new CanalDeclaredColumns(root));
    }

    private static CdcOperation requireOp(JsonNode root) {
        JsonNode typeNode = root.get("type");
        if (typeNode == null || typeNode.isNull()) {
            throw new CdcRecordConversionException(
                    "Canal JSON missing required 'type' field", null);
        }
        return mapOp(typeNode.asText());
    }

    private static JsonNode requireDataArray(JsonNode root) {
        JsonNode dataArray = root.get("data");
        if (dataArray == null || !dataArray.isArray()) {
            throw new CdcRecordConversionException(
                    "Canal JSON missing or invalid 'data' array", null);
        }
        if (dataArray.isEmpty()) {
            throw new CdcRecordConversionException("Canal JSON 'data' array is empty", null);
        }
        return dataArray;
    }

    private static String resolveTableName(JsonNode root) {
        String database = textOrEmpty(root, "database");
        String table = textOrEmpty(root, "table");
        return database.isEmpty() ? table : database + "." + table;
    }

    private static List<CdcEnvelope> buildEnvelopeList(JsonNode dataArray, JsonNode oldArray,
                                                       CdcOperation op, String tableName,
                                                       Optional<Instant> eventTime, Map<String, String> sourceInfo,
                                                       CanalDeclaredColumns declaredColumns) {
        List<CdcEnvelope> envelopes = new ArrayList<>(dataArray.size());
        for (int i = 0; i < dataArray.size(); i++) {
            CdcRow after = (op == CdcOperation.DELETE)
                    ? null : CdcRowParser.requireRow(declaredColumns.normalize(dataArray.get(i)), "after");
            CdcRow before = switch (op) {
                case INSERT -> null;
                case DELETE -> CdcRowParser.requireRow(declaredColumns.normalize(dataArray.get(i)), "before");
                case UPDATE -> CdcRowParser.restoreBefore(after, declaredColumns.normalize(oldArray.get(i)));
            };
            envelopes.add(new CdcEnvelope(op, tableName, before, after,
                    eventTime, 0, sourceInfo));
        }
        return envelopes;
    }

    private static CdcOperation mapOp(String type) {
        return switch (type.toUpperCase(Locale.ROOT)) {
            case "INSERT" -> CdcOperation.INSERT;
            case "UPDATE" -> CdcOperation.UPDATE;
            case "DELETE" -> CdcOperation.DELETE;
            default -> throw new CdcRecordConversionException(
                    "Unknown Canal operation type: " + type, null);
        };
    }

    private static String textOrEmpty(JsonNode root, String field) {
        JsonNode node = root.get(field);
        return (node != null && !node.isNull()) ? node.asText() : "";
    }
}
