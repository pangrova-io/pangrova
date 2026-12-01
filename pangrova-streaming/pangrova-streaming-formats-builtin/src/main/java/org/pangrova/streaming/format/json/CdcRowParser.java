package org.pangrova.streaming.format.json;

import com.fasterxml.jackson.databind.JsonNode;

import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.exception.CdcRecordConversionException;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Shared JSON-to-CdcRow parsing utilities used by all CDC format converters.
 *
 * <p>Stateless and thread-safe. All methods are static.</p>
 */
public final class CdcRowParser {

    private CdcRowParser() {}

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
                entry -> columns.put(entry.getKey(), extractValue(entry.getValue())));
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
        CdcRow changed = requireRow(oldFields, "old");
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
     * @return typed Java value (Integer, Long, Double, Boolean, String, or null)
     */
    private static Object extractValue(JsonNode valueNode) {
        if (valueNode == null || valueNode.isNull()) {
            return null;
        }
        if (valueNode.isInt()) return valueNode.intValue();
        if (valueNode.isLong()) return valueNode.longValue();
        if (valueNode.isDouble() || valueNode.isFloat()) return valueNode.doubleValue();
        if (valueNode.isBoolean()) return valueNode.booleanValue();
        return valueNode.asText();
    }
}
