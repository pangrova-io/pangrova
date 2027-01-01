package org.pangrova.client.http;

import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.client.http.constants.HttpStatusCodes;
import org.pangrova.common.client.metadata.MetadataTableIdentifier;
import org.pangrova.common.client.metadata.MetadataColumnInfo;
import org.pangrova.common.client.exception.PangrovaProtocolException;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** Validates the sole catalog REST metadata contract; malformed responses are never empty metadata. */
final class CatalogMetadataParser {
    private CatalogMetadataParser() {}

    static List<String> parseCatalogs(JsonNode root) {
        return namespaces(root).stream().map(parts -> {
            require(parts.size() == 1, "Catalog namespace must contain exactly one component");
            return parts.get(0);
        }).distinct().sorted().toList();
    }

    static List<String> parseSchemas(JsonNode root, String catalog) {
        var schemas = new ArrayList<String>();
        for (var parts : namespaces(root)) {
            require(parts.size() == 2 && parts.get(0).equals(catalog), "Schema namespace does not match catalog");
            schemas.add(parts.get(1));
        }
        return schemas.stream().distinct().sorted().toList();
    }

    private static List<List<String>> namespaces(JsonNode root) {
        var result = new ArrayList<List<String>>();
        for (var namespace : array(root, "namespaces")) result.add(namespaceParts(namespace));
        return List.copyOf(result);
    }

    static List<MetadataTableIdentifier> parseTables(JsonNode root) {
        var tables = new ArrayList<MetadataTableIdentifier>();
        for (var id : array(root, "identifiers")) {
            tables.add(new MetadataTableIdentifier(
                    namespaceParts(id.get("namespace")), text(id, "name")));
        }
        return List.copyOf(tables);
    }

    /** Reads Pangrova's own projection; the format document under {@code metadata} is never parsed here. */
    static List<MetadataColumnInfo> parseColumns(JsonNode root) {
        JsonNode metadata = object(root).get("pangrova-metadata");
        if (metadata == null || !metadata.isObject()) throw invalid("Missing table metadata");
        Integer current = optionalInteger(metadata, "currentSchemaId");
        var schemas = array(metadata, "schemas");
        JsonNode selected = null;
        if (current == null) {
            require(schemas.size() == 1, "Schema selection requires published schema identifiers");
            selected = schemas.get(0);
        } else {
            for (var schema : schemas) {
                Integer schemaId = optionalInteger(schema, "schemaId");
                require(schemaId != null, "Schema identifier is absent while a current schema is published");
                if (schemaId.equals(current)) {
                    require(selected == null, "Duplicate current schema");
                    selected = schema;
                }
            }
        }
        if (selected == null) throw invalid("Current schema is absent");
        var columns = new ArrayList<MetadataColumnInfo>();
        for (var field : array(selected, "fields")) {
            columns.add(new MetadataColumnInfo(optionalInteger(field, "id"), text(field, "name"),
                    text(field, "type"), optionalBoolean(field, "required").orElse(null)));
        }
        return List.copyOf(columns);
    }

    private static List<String> namespaceParts(JsonNode node) {
        if (node == null || !node.isArray() || node.isEmpty()) throw invalid("Namespace must contain components");
        var parts = new ArrayList<String>();
        for (var part : node) {
            require(part.isTextual() && !part.textValue().isEmpty(), "Namespace component must be nonempty text");
            require(!part.textValue().contains("\u001f"), "Namespace component contains reserved separator");
            parts.add(part.textValue());
        }
        return List.copyOf(parts);
    }

    private static JsonNode array(JsonNode node, String field) {
        var value = object(node).get(field);
        if (value == null || !value.isArray()) throw invalid("Expected metadata array: " + field);
        return value;
    }

    private static String text(JsonNode node, String field) {
        var value = object(node).get(field);
        if (value == null || !value.isTextual() || value.textValue().isEmpty()) {
            throw invalid("Expected metadata text: " + field);
        }
        return value.textValue();
    }

    private static int integer(JsonNode node, String field) {
        var value = object(node).get(field);
        if (value == null || !value.isIntegralNumber() || !value.canConvertToInt()) {
            throw invalid("Expected metadata integer: " + field);
        }
        return value.intValue();
    }

    /** An explicitly null value means the connector does not publish it; an absent field is invalid. */
    private static Integer optionalInteger(JsonNode node, String field) {
        JsonNode value = object(node).get(field);
        if (value == null) throw invalid("Expected metadata field: " + field);
        return value.isNull() ? null : integer(node, field);
    }

    /** An explicitly null value means the connector does not publish it; an absent field is invalid. */
    private static Optional<Boolean> optionalBoolean(JsonNode node, String field) {
        JsonNode value = object(node).get(field);
        if (value == null) throw invalid("Expected metadata field: " + field);
        if (value.isNull()) return Optional.empty();
        if (!value.isBoolean()) throw invalid("Expected metadata boolean: " + field);
        return Optional.of(value.booleanValue());
    }

    private static void require(boolean valid, String message) {
        if (!valid) throw invalid(message);
    }

    private static JsonNode object(JsonNode node) {
        if (node == null || !node.isObject()) throw invalid("Expected metadata object");
        return node;
    }

    private static PangrovaProtocolException invalid(String message) {
        return new PangrovaProtocolException(
                ClientFailureCode.INVALID_CATALOG_METADATA_RESPONSE.code(), message, HttpStatusCodes.OK);
    }
}
