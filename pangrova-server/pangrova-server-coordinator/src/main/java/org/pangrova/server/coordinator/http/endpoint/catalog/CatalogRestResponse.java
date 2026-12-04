package org.pangrova.server.coordinator.http.endpoint.catalog;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

import java.util.List;
import java.util.Map;

/**
 * Typed response DTOs for the REST catalog API, following the open table format REST specification.
 * Each nested record represents a specific response shape for compile-time type safety.
 */
public final class CatalogRestResponse {

    private CatalogRestResponse() {}

    /** GET /v1/config response. */
    public record ConfigResponse(
            Map<String, String> overrides,
            Map<String, String> defaults,
            List<String> endpoints) {
        public ConfigResponse {
            overrides = Map.copyOf(overrides);
            defaults = Map.copyOf(defaults);
            endpoints = List.copyOf(endpoints);
        }
    }

    /** GET /v1/namespaces response. */
    public record ListNamespacesResponse(List<List<String>> namespaces) {
        public ListNamespacesResponse {
            namespaces = namespaces.stream().map(List::copyOf).toList();
        }
    }

    /** GET /v1/namespaces/{ns} response. */
    public record GetNamespaceResponse(
            List<String> namespace,
            Map<String, String> properties) {
        public GetNamespaceResponse {
            namespace = List.copyOf(namespace);
            properties = properties == null ? null : Map.copyOf(properties);
        }
    }

    /** POST /v1/namespaces response (same shape as GET). */
    public record CreateNamespaceResponse(
            List<String> namespace,
            Map<String, String> properties) {
        public CreateNamespaceResponse {
            namespace = List.copyOf(namespace);
            properties = properties == null ? null : Map.copyOf(properties);
        }
    }

    /** POST /v1/namespaces/{ns}/properties response. */
    public record UpdatePropertiesResponse(
            List<String> updated,
            List<String> removed,
            List<String> missing) {
        public UpdatePropertiesResponse {
            updated = List.copyOf(updated);
            removed = List.copyOf(removed);
            missing = List.copyOf(missing);
        }
    }

    /** GET /v1/namespaces/{ns}/tables response. */
    public record ListTablesResponse(List<TableIdentifier> identifiers) {
        public ListTablesResponse {
            identifiers = List.copyOf(identifiers);
        }
    }

    /** Table identifier within a namespace. */
    public record TableIdentifier(List<String> namespace, String name) {
        public TableIdentifier {
            namespace = List.copyOf(namespace);
        }
    }

    /**
     * GET /v1/namespaces/{ns}/tables/{table} response.
     *
     * <p>{@code metadata-location} and {@code metadata} are the table format's own document and are
     * emitted only when the connector publishes one, so an Iceberg REST client can parse them with its
     * own parser. {@code pangrova-metadata} is Pangrova's format-agnostic projection of the same table
     * for Pangrova clients; it never replaces or imitates the format document.</p>
     *
     * @param metadataLocation  the connector-published metadata file, or absent when the format publishes none
     * @param metadata          the format's own metadata document, or absent when the connector publishes none
     * @param pangrovaMetadata  Pangrova's typed projection of the connector declaration
     */
    public record LoadTableResponse(
            @JsonProperty("metadata-location") @JsonInclude(JsonInclude.Include.NON_NULL) String metadataLocation,
            @JsonInclude(JsonInclude.Include.NON_NULL) JsonNode metadata,
            @JsonProperty("pangrova-metadata") TableMetadataPayload pangrovaMetadata) {}

    /**
     * Table metadata projected from the connector declaration. Every optional value stays null
     * when the connector owner does not publish it; no identity, location, format version,
     * schema identifier or partition spec identifier is invented for a format that does not
     * declare one.
     */
    public record TableMetadataPayload(
            Integer formatVersion,
            String tableUuid,
            String location,
            List<SchemaPayload> schemas,
            Integer currentSchemaId,
            List<PartitionSpecPayload> partitionSpecs,
            Integer defaultSpecId,
            Map<String, String> properties) {
        public TableMetadataPayload {
            schemas = List.copyOf(schemas);
            partitionSpecs = List.copyOf(partitionSpecs);
            properties = Map.copyOf(properties);
        }
    }

    /**
     * Schema representation in REST catalog responses.
     *
     * @param schemaId the format-assigned schema identifier, or null when the connector does not publish one
     */
    public record SchemaPayload(
            Integer schemaId,
            List<FieldPayload> fields) {
        public SchemaPayload {
            fields = List.copyOf(fields);
        }
    }

    /**
     * Field representation in REST catalog responses.
     *
     * @param id       source field identifier, or null when the format does not assign one
     * @param required declared nullability, or null when the connector does not publish it
     */
    public record FieldPayload(
            Integer id,
            String name,
            String type,
            Boolean required) {}

    /**
     * Partition spec representation.
     *
     * @param specId the format-assigned spec identifier, or null when the connector does not publish one
     */
    public record PartitionSpecPayload(
            Integer specId,
            List<PartitionFieldPayload> fields) {
        public PartitionSpecPayload {
            fields = List.copyOf(fields);
        }
    }

    /** Partition field representation. */
    public record PartitionFieldPayload(
            String name,
            String transform,
            int sourceId,
            int fieldId) {}

    /** GET /v1/namespaces/{ns}/views response. */
    public record ListViewsResponse(List<TableIdentifier> identifiers) {
        public ListViewsResponse {
            identifiers = List.copyOf(identifiers);
        }
    }

    /** Error response following REST catalog specification. */
    public record ErrorResponse(ErrorBody error) {}

    /** Error body with message, type, and code. */
    public record ErrorBody(String message, String type, int code) {}
}
