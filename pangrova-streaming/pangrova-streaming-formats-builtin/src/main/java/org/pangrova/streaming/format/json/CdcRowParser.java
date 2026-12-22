package org.pangrova.streaming.format.json;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.JsonNodeFeature;

import org.pangrova.common.json.JsonMapperFactory;

import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Shared JSON-to-CdcRow parsing utilities used by all CDC format converters.
 *
 * <p>Stateless and thread-safe. All methods are static.</p>
 */
public final class CdcRowParser {

    private CdcRowParser() {}

    /** Retain exact source decimal scale before mapping the decoded row into typed columns. */
    public static ObjectMapper newMapper() {
        return JsonMapperFactory.create().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                .configure(JsonNodeFeature.STRIP_TRAILING_BIGDECIMAL_ZEROES, false);
    }

    /**
     * Converts a JSON object node to a {@link CdcRow}.
     *
     * @param node JSON object representing a row, or null
     * @return CdcRow if node is a non-null object, null otherwise
     */
    public static CdcRow toCdcRow(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (!node.isObject()) {
            throw new CdcRecordConversionException("CDC row must be a JSON object", null);
        }
        Map<String, Object> columns = new LinkedHashMap<>();
        node.fields().forEachRemaining(
                entry -> columns.put(entry.getKey(), decodeValue(entry.getValue())));
        return CdcRow.of(columns);
    }

    /** Rejects a missing or non-object mandatory change image. */
    public static CdcRow requireRow(JsonNode node, String side) {
        CdcRow row = toCdcRow(node);
        if (row == null) {
            throw new CdcRecordConversionException("CDC data change is missing its required " + side + " row", null);
        }
        return row;
    }

    /** Restores the complete before row from a complete after row and source-proven changed old fields. */
    public static CdcRow restoreBefore(CdcRow after, JsonNode oldFields) {
        return restoreBeforeFromChangedRow(after, requireRow(oldFields, "old"));
    }

    /** Restores a complete before row after source-specific types have been decoded. */
    public static CdcRow restoreBeforeFromChangedRow(CdcRow after, CdcRow changed) {
        if (after == null || !after.columnNames().containsAll(changed.columnNames())) {
            throw new CdcRecordConversionException("CDC old fields are not part of its complete after row", null);
        }
        Map<String, Object> complete = new LinkedHashMap<>(after.toMap());
        complete.putAll(changed.toMap());
        return CdcRow.of(complete);
    }

    /**
     * Extracts a typed Java value from a JSON value node.
     *
     * @param valueNode JSON value node
     * @return exact scalar, immutable nested list/map, or explicit null
     */
    public static Object decodeValue(JsonNode valueNode) {
        if (valueNode == null || valueNode.isNull()) {
            return null;
        }
        if (valueNode.isInt()) return valueNode.intValue();
        if (valueNode.isLong()) return valueNode.longValue();
        if (valueNode.isFloatingPointNumber() || valueNode.isBigInteger()) return valueNode.decimalValue();
        if (valueNode.isBoolean()) return valueNode.booleanValue();
        if (valueNode.isTextual()) return valueNode.textValue();
        if (valueNode.isArray()) {
            List<Object> elements = new ArrayList<>(valueNode.size());
            valueNode.forEach(element -> elements.add(decodeValue(element)));
            return Collections.unmodifiableList(elements);
        }
        if (valueNode.isObject()) {
            Map<String, Object> members = new LinkedHashMap<>();
            valueNode.fields().forEachRemaining(entry ->
                    members.put(entry.getKey(), decodeValue(entry.getValue())));
            return Collections.unmodifiableMap(members);
        }
        throw new CdcRecordConversionException("Unsupported CDC JSON value type " + valueNode.getNodeType(), null);
    }
}
