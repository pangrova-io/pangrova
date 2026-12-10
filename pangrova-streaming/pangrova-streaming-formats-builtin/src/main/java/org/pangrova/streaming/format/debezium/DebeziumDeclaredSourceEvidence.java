package org.pangrova.streaming.format.debezium;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence.KeyField;
import org.pangrova.streaming.api.enums.CdcSourceScalarType;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence.TransactionPosition;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence.TransportKey;
import org.pangrova.streaming.api.source.SourceRecord;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;

/** Reads declarations only; the existing row decoder and all publication checks remain independent. */
final class DebeziumDeclaredSourceEvidence {

    private DebeziumDeclaredSourceEvidence() { }

    static CdcDeclaredSourceEvidence observe(ObjectMapper mapper, SourceRecord record) {
        var key = transportKey(mapper, record.key());
        var transaction = read(mapper, record.value())
                .map(root -> root.has("payload") ? root.path("payload") : root)
                .flatMap(DebeziumDeclaredSourceEvidence::transaction);
        return new CdcDeclaredSourceEvidence(key, transaction);
    }

    private static Optional<JsonNode> read(ObjectMapper mapper, byte[] encoded) {
        if (encoded == null) {
            return Optional.empty();
        }
        try {
            return Optional.ofNullable(mapper.readTree(encoded));
        } catch (IOException unknownFormat) {
            // The value format does not declare the independent key format. Never guess.
            return Optional.empty();
        }
    }

    private static Optional<TransportKey> transportKey(ObjectMapper mapper, byte[] encoded) {
        var root = read(mapper, encoded);
        if (root.isEmpty()) {
            return Optional.empty();
        }
        JsonNode key = root.orElseThrow();
        JsonNode schema = key.path("schema");
        JsonNode payload = key.path("payload");
        if (!key.isObject() || key.size() != 2 || !"struct".equals(schema.path("type").asText())
                || !schema.path("fields").isArray() || !payload.isObject()) {
            return Optional.empty();
        }
        var fields = declaredFields(schema.path("fields"), payload);
        if (fields.isEmpty()) {
            return Optional.empty();
        }
        try {
            return Optional.of(new TransportKey(nonblankText(schema.get("name")),
                    Sha256Digests.sha256Hex(mapper.writeValueAsBytes(schema)),
                    Sha256Digests.sha256Hex(encoded), fields.orElseThrow()));
        } catch (IOException unknownSchema) {
            return Optional.empty();
        }
    }

    private static Optional<List<KeyField>> declaredFields(JsonNode declarations, JsonNode payload) {
        if (declarations.isEmpty() || declarations.size() != payload.size()) {
            return Optional.empty();
        }
        var fields = new ArrayList<KeyField>();
        var names = new HashSet<String>();
        for (var declaration : declarations) {
            var name = nonblankText(declaration.get("field"));
            if (name.isEmpty() || !names.add(name.orElseThrow())
                    || !declaration.path("optional").isBoolean() || declaration.hasNonNull("name")) {
                return Optional.empty();
            }
            CdcSourceScalarType type = scalarType(declaration.path("type").asText());
            if (type == null) {
                return Optional.empty();
            }
            var value = scalarValue(type, payload.path(name.orElseThrow()));
            if (value == null) {
                return Optional.empty();
            }
            fields.add(new KeyField(name.orElseThrow(), type, declaration.path("optional").booleanValue(), value));
        }
        return Optional.of(List.copyOf(fields));
    }

    private static CdcSourceScalarType scalarType(String type) {
        return switch (type) {
            case "boolean" -> CdcSourceScalarType.BOOLEAN;
            case "int8" -> CdcSourceScalarType.INT8;
            case "int16" -> CdcSourceScalarType.INT16;
            case "int32" -> CdcSourceScalarType.INT32;
            case "int64" -> CdcSourceScalarType.INT64;
            case "string" -> CdcSourceScalarType.STRING;
            default -> null;
        };
    }

    private static Object scalarValue(CdcSourceScalarType type, JsonNode value) {
        return switch (type) {
            case BOOLEAN -> value.isBoolean() ? value.booleanValue() : null;
            case STRING -> value.isTextual() ? value.textValue() : null;
            case INT8 -> fits(value, Byte.MIN_VALUE, Byte.MAX_VALUE) ? (byte) value.intValue() : null;
            case INT16 -> fits(value, Short.MIN_VALUE, Short.MAX_VALUE) ? (short) value.intValue() : null;
            case INT32 -> fits(value, Integer.MIN_VALUE, Integer.MAX_VALUE) ? value.intValue() : null;
            case INT64 -> fits(value, Long.MIN_VALUE, Long.MAX_VALUE) ? value.longValue() : null;
        };
    }

    private static boolean fits(JsonNode value, long min, long max) {
        return value.isIntegralNumber() && value.canConvertToLong()
                && value.longValue() >= min && value.longValue() <= max;
    }

    private static Optional<TransactionPosition> transaction(JsonNode body) {
        var declared = body.path("transaction");
        var id = nonblankText(declared.get("id"));
        var total = declared.path("total_order");
        var collection = declared.path("data_collection_order");
        if (id.isEmpty() || !fits(total, 1, Long.MAX_VALUE)
                || !fits(collection, 1, total.longValue())) {
            return Optional.empty();
        }
        return Optional.of(new TransactionPosition(id.orElseThrow(), total.longValue(), collection.longValue()));
    }

    private static Optional<String> nonblankText(JsonNode node) {
        return node != null && node.isTextual() && !node.textValue().isBlank()
                ? Optional.of(node.textValue()) : Optional.empty();
    }
}
