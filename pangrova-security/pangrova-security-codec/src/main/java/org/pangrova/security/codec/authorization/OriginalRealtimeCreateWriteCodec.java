package org.pangrova.security.codec.authorization;

import java.util.HashSet;
import java.util.Set;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.pangrova.security.api.authorization.OriginalRealtimeCreateWrite;

/** Strict additive member of the existing canonical write receipt, not new authentication. */
final class OriginalRealtimeCreateWriteCodec {
    private static final String DOMAIN = "original-realtime-create-v1";
    private static final Set<String> FIELDS = Set.of("domain", "executionId", "principal", "tenantId", "tableId",
            "datasetUri", "catalogIncarnation", "catalogRevision", "sourceGeneration", "sourceRevision",
            "sourceVersion", "physicalSchemaSha256", "originalDefinitionSha256");

    private OriginalRealtimeCreateWriteCodec() {}

    static void write(ObjectNode node, OriginalRealtimeCreateWrite value) {
        node.put("domain", DOMAIN);
        node.put("executionId", value.executionId());
        node.put("principal", value.principal());
        node.put("tenantId", value.tenantId());
        node.put("tableId", value.tableId());
        node.put("datasetUri", value.datasetUri());
        node.put("catalogIncarnation", value.catalogIncarnation());
        node.put("catalogRevision", value.catalogRevision());
        node.put("sourceGeneration", value.sourceGeneration());
        node.put("sourceRevision", value.sourceRevision());
        node.put("sourceVersion", value.sourceVersion());
        node.put("physicalSchemaSha256", value.physicalSchemaSha256());
        node.put("originalDefinitionSha256", value.originalDefinitionSha256());
    }

    static OriginalRealtimeCreateWrite read(JsonNode node) {
        var fields = new HashSet<String>();
        node.fieldNames().forEachRemaining(fields::add);
        if (!node.isObject() || !FIELDS.equals(fields) || !DOMAIN.equals(text(node, "domain"))) {
            throw new IllegalArgumentException("Invalid original realtime CREATE provenance");
        }
        return new OriginalRealtimeCreateWrite(text(node, "executionId"), text(node, "principal"),
                text(node, "tenantId"), text(node, "tableId"), text(node, "datasetUri"),
                text(node, "catalogIncarnation"), number(node, "catalogRevision"), number(node, "sourceGeneration"),
                number(node, "sourceRevision"), number(node, "sourceVersion"), text(node, "physicalSchemaSha256"),
                text(node, "originalDefinitionSha256"));
    }

    private static String text(JsonNode node, String name) {
        var value = node.required(name);
        if (!value.isTextual()) throw new IllegalArgumentException("Invalid original realtime CREATE text");
        return value.textValue();
    }

    private static long number(JsonNode node, String name) {
        var value = node.required(name);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new IllegalArgumentException("Invalid original realtime CREATE version");
        }
        return value.longValue();
    }
}
