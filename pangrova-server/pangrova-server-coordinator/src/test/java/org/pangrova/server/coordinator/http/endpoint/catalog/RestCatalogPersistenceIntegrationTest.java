package org.pangrova.server.coordinator.http.endpoint.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.metadata.MetadataColumnInfo;
import org.pangrova.common.client.metadata.MetadataTableIdentifier;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrap;
import org.pangrova.server.coordinator.bootstrap.MetaCoordinatorFixture;
import org.pangrova.server.coordinator.testinfra.SignedOidcCoordinatorTestBase;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrapConfig;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * REST catalog acceptance against a signed MetaServer deployment and a real Iceberg connector: every namespace and
 * table mutation must be observable from a second Coordinator and after a full restart, with the
 * connector's own table identity and schema preserved byte for byte.
 */
class RestCatalogPersistenceIntegrationTest extends ContainerTestBase {
    private static final String AUDIENCE = "rest-catalog-persistence-tests";
    private static final String PRINCIPAL = "lake-owner";
    private static final String CATALOG = "rest_iceberg";
    private static final String SCHEMA = "analytics";
    private static final String TABLE = "events";
    private static final String NAMESPACE = CATALOG + "\u001f" + SCHEMA;
    private static final String ENCODED_NAMESPACE = CATALOG + "%1F" + SCHEMA;
    private static final String RATE_LIMIT_PROPERTY = "pangrova.http.max-requests-per-minute";

    private static final ObjectMapper MAPPER = JsonMapperFactory.create();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @TempDir Path temporary;

    @Test
    void catalogNamespaceLifecycleIsDurableAcrossCoordinatorsAndRestarts() throws Exception {
        String prior = System.getProperty(RATE_LIMIT_PROPERTY);
        System.setProperty(RATE_LIMIT_PROPERTY, "100000");
        try {
            verify(temporary);
        } finally {
            if (prior == null) {
                System.clearProperty(RATE_LIMIT_PROPERTY);
            } else {
                System.setProperty(RATE_LIMIT_PROPERTY, prior);
            }
        }
    }

    private static void verify(Path temporary) throws Exception {
        String tenantId = "tenant-a";
        var peer = UUID.randomUUID().toString();
        String warehouse = temporary.resolve("warehouse").toString();
        try (var issuer = new SignedOidcIssuer(); var authority = new MetaCoordinatorFixture(temporary, 16, true)) {
            var first = authority.start(configuration("rest-catalog-first", issuer.uri(), peer));
            var second = authority.start(configuration("rest-catalog-second", issuer.uri(), peer));
            JsonNode onFirst;

            try {

                try {
                    createOnFirst(first, issuer, warehouse, tenantId);
                    onFirst = assertReadableAndCapture(first, issuer, warehouse);
                    assertThat(assertReadableAndCapture(second, issuer, warehouse)).isEqualTo(onFirst);
                    updateProperties(first, issuer);
                    assertThat(namespaceProperties(second, issuer).get("owner").asText()).isEqualTo("data-team");
                } finally {
                    second.shutdown();
                }
            } finally {
                first.shutdown();
            }

            // Both Coordinators are gone; a fresh process must still read the same durable state.
            var restarted = authority.start(configuration("rest-catalog-restarted", issuer.uri(), peer));

            try {
                assertThat(assertReadableAndCapture(restarted, issuer, warehouse)).isEqualTo(onFirst);
                assertThat(namespaceProperties(restarted, issuer).get("owner").asText()).isEqualTo("data-team");
                dropOnRestarted(restarted, issuer);
            } finally {
                restarted.shutdown();
            }
        }
    }

    private static void createOnFirst(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer, String warehouse,
            String tenantId) throws Exception {
        var catalog = send(coordinator, issuer, "POST", "/v1/namespaces", """
                {"namespace":["%s"],"properties":{"connector":"iceberg","type":"hadoop","warehouse":"%s",
                "allowed-tenants":"%s"}}"""
                .formatted(CATALOG, warehouse, tenantId));
        assertThat(catalog.statusCode()).as(catalog.body()).isEqualTo(200);

        var schema = send(coordinator, issuer, "POST", "/v1/namespaces", """
                {"namespace":["%s","%s"],"properties":{}}""".formatted(CATALOG, SCHEMA));
        assertThat(schema.statusCode()).as(schema.body()).isEqualTo(200);

        var table = send(coordinator, issuer, "POST", "/v1/namespaces/" + ENCODED_NAMESPACE + "/tables", """
                {"name":"%s","schema":{"type":"struct","fields":[
                  {"id":1,"name":"id","type":"BIGINT","required":true},
                  {"id":2,"name":"name","type":"VARCHAR","required":false}]}}""".formatted(TABLE));
        assertThat(table.statusCode()).as(table.body()).isEqualTo(200);
    }

    /** Reads through the official client and returns the raw connector projection for comparison. */
    private static JsonNode assertReadableAndCapture(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer,
            String warehouse) throws Exception {
        try (var client = client(coordinator, issuer)) {
            assertThat(client.listCatalogs()).contains(CATALOG);
            assertThat(client.listSchemas(CATALOG)).contains(SCHEMA);
            assertThat(client.listTables(NAMESPACE))
                    .extracting(MetadataTableIdentifier::name).containsExactly(TABLE);
            var info = client.loadTableMetadata(List.of(CATALOG, SCHEMA), TABLE);
            assertThat(info.columns()).extracting(MetadataColumnInfo::name).containsExactly("id", "name");
            // The connector SPI publishes no nullability, so the API must not invent one.
            assertThat(info.columns()).extracting(MetadataColumnInfo::required).containsOnlyNulls();
        }
        JsonNode payload = tablePayload(coordinator, issuer);
        assertThat(payload.get("formatVersion").isNull()).as("formatVersion").isFalse();
        assertThat(payload.get("tableUuid").asText()).as("tableUuid").isNotBlank();
        assertThat(payload.get("location").asText()).as("location").isNotBlank();

        // Schema and partition spec identifiers must be the format's own values, not regenerated ones.
        JsonNode original = originalTableMetadata(warehouse);
        assertPublishedIdentifier(payload.get("currentSchemaId"), "currentSchemaId",
                original.get("current-schema-id"));
        assertPublishedIdentifier(payload.get("schemas").get(0).get("schemaId"), "schemaId",
                original.get("schemas").get(0).get("schema-id"));
        assertPublishedIdentifier(payload.get("defaultSpecId"), "defaultSpecId",
                original.get("default-spec-id"));
        assertPublishedIdentifier(payload.get("partitionSpecs").get(0).get("specId"), "specId",
                original.get("partition-specs").get(0).get("spec-id"));
        assertThat(payload.get("partitionSpecs").get(0).get("fields")).as("partition fields").isEmpty();

        // The published metadata location must be the format's own current metadata file, never the table root.
        JsonNode tableDocument = tableResponse(coordinator, issuer);
        JsonNode publishedLocation = tableDocument.get("metadata-location");
        assertThat(publishedLocation != null && publishedLocation.isTextual() && !publishedLocation.asText().isBlank())
                .as("metadata-location is published").isTrue();
        assertThat(publishedLocation.asText()).as("metadata-location is not the table root")
                .isNotEqualTo(payload.get("location").asText());
        assertThat(publishedLocation.asText()).as("metadata-location")
                .endsWith(originalMetadataFile(warehouse).getFileName().toString());

        // The Iceberg-shaped document is the format's own serialization, so an official REST client
        // can parse it with its own parser; Pangrova's projection stays under its vendor key.
        JsonNode formatDocument = tableDocument.get("metadata");
        assertThat(formatDocument.get("format-version").asInt()).as("format-version").isEqualTo(2);
        assertThat(formatDocument.get("table-uuid").asText()).as("table-uuid")
                .isEqualTo(originalTableMetadata(warehouse).get("table-uuid").asText());
        assertThat(formatDocument.get("current-schema-id")).as("current-schema-id")
                .isEqualTo(originalTableMetadata(warehouse).get("current-schema-id"));
        assertThat(formatDocument.get("schemas").get(0).get("type").asText()).as("schema type").isEqualTo("struct");
        return payload;
    }

    /** A published identifier must be present and equal the format's own value; null is never a match. */
    private static void assertPublishedIdentifier(JsonNode published, String name, JsonNode original) {
        assertThat(published != null && published.isIntegralNumber()).as(name + " is published").isTrue();
        assertThat(published.asInt()).as(name).isEqualTo(original.asInt());
    }

    /** Reads the format's own metadata file so the published projection can be compared to it. */
    private static JsonNode originalTableMetadata(String warehouse) throws Exception {
        return MAPPER.readTree(originalMetadataFile(warehouse).toFile());
    }

    /** Locates the format's own current metadata file inside the temporary warehouse. */
    private static Path originalMetadataFile(String warehouse) throws Exception {
        try (var files = Files.walk(Path.of(warehouse))) {
            return files.filter(file -> file.getFileName().toString().endsWith(".metadata.json"))
                    .max(Comparator.comparing(file -> file.getFileName().toString()))
                    .orElseThrow(() -> new IllegalStateException("No Iceberg table metadata file was written"));
        }
    }

    private static void updateProperties(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer) throws Exception {
        var updated = send(coordinator, issuer, "POST", "/v1/namespaces/" + CATALOG + "/properties", """
                {"updates":{"owner":"data-team"},"removals":["absent_key"]}""");
        assertThat(updated.statusCode()).as(updated.body()).isEqualTo(200);
        JsonNode body = MAPPER.readTree(updated.body());
        assertThat(body.get("updated").get(0).asText()).isEqualTo("owner");
        assertThat(body.get("removed")).isEmpty();
        assertThat(body.get("missing").get(0).asText()).isEqualTo("absent_key");
    }

    private static void dropOnRestarted(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer) throws Exception {
        assertThat(send(coordinator, issuer, "DELETE",
                "/v1/namespaces/" + ENCODED_NAMESPACE + "/tables/" + TABLE, null).statusCode()).isEqualTo(204);
        assertThat(send(coordinator, issuer, "GET",
                "/v1/namespaces/" + ENCODED_NAMESPACE + "/tables/" + TABLE, null).statusCode()).isEqualTo(404);
        assertThat(send(coordinator, issuer, "DELETE", "/v1/namespaces/" + CATALOG, null).statusCode())
                .isEqualTo(204);
        assertThat(send(coordinator, issuer, "GET", "/v1/namespaces/" + CATALOG, null).statusCode()).isEqualTo(404);
    }

    private static JsonNode tablePayload(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer)
            throws Exception {
        return tableResponse(coordinator, issuer).get("pangrova-metadata");
    }

    private static JsonNode tableResponse(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer)
            throws Exception {
        var response = send(coordinator, issuer, "GET",
                "/v1/namespaces/" + ENCODED_NAMESPACE + "/tables/" + TABLE, null);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return MAPPER.readTree(response.body());
    }

    private static JsonNode namespaceProperties(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer)
            throws Exception {
        var response = send(coordinator, issuer, "GET", "/v1/namespaces/" + CATALOG, null);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return MAPPER.readTree(response.body()).get("properties");
    }

    private static HttpResponse<String> send(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer,
            String method, String path, String body) throws Exception {
        var builder = HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + coordinator.getHttpPort() + path))
                .timeout(Duration.ofSeconds(30))
                .header("Authorization", "Bearer " + issuer.token(AUDIENCE, true, PRINCIPAL));
        if (body == null) {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            builder.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(body));
        }
        return HTTP.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static PangrovaRestClient client(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer)
            throws Exception {
        return PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                .coordinatorPort(coordinator.getHttpPort())
                .authentication(ClientAuthentication.bearer(issuer.token(AUDIENCE, true, PRINCIPAL))).build();
    }

    private static CoordinatorBootstrapConfig configuration(String label, String issuer, String peer) {
        var core = new CoordinatorBootstrapConfig.CoreConfig(label + "-" + UUID.randomUUID(), 0,
                CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS, CoordinatorDeploymentRole.QUERY, "127.0.0.1");
        var base = CoordinatorBootstrapConfig.FeatureFlags.allDisabled();
        var flags = new CoordinatorBootstrapConfig.FeatureFlags(false, true, false, false,
                false, true, false, false, false, false, false, false,
                base.shuffleMode(), List.of(), base.shuffleProvider(), Map.of());
        var security = SignedOidcCoordinatorTestBase.oauth(issuer, AUDIENCE, peer);
        return new CoordinatorBootstrapConfig(core, flags, CoordinatorBootstrapConfig.QueryConfig.defaults(),
                CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), security, null);
    }
}
