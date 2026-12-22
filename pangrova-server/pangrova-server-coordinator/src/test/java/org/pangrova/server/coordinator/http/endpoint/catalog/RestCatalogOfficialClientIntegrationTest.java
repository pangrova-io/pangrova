package org.pangrova.server.coordinator.http.endpoint.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.persistence.jdbc.migration.SchemaMigrationRunner;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrap;
import org.pangrova.server.coordinator.bootstrap.CoordinatorBootstrapConfig;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.postgresql.ds.PGSimpleDataSource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * REST catalog acceptance through the official Iceberg REST client against real PostgreSQL and a real
 * Iceberg connector: the client must discover the served routes, load the table with its own parser,
 * and read the published metadata document through its own file IO.
 */
class RestCatalogOfficialClientIntegrationTest extends ContainerTestBase {
    private static final String AUDIENCE = "rest-catalog-official-client-tests";
    private static final String PRINCIPAL = "alice";
    private static final String ROLE = "rest_catalog_official_client";
    private static final String CATALOG = "official_iceberg";
    private static final String SCHEMA = "analytics";
    private static final String TABLE = "events";
    private static final String ENCODED_NAMESPACE = CATALOG + "%1F" + SCHEMA;
    private static final String RATE_LIMIT_PROPERTY = "pangrova.http.max-requests-per-minute";

    private static final ObjectMapper MAPPER = JsonMapperFactory.create();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @TempDir Path temporary;

    @Test
    void officialClientLoadsTheTableAndReadsItsPublishedMetadata() throws Exception {
        String prior = System.getProperty(RATE_LIMIT_PROPERTY);
        System.setProperty(RATE_LIMIT_PROPERTY, "100000");
        try {
            verify((PGSimpleDataSource) MigratedPostgres.create(), temporary);
        } finally {
            if (prior == null) {
                System.clearProperty(RATE_LIMIT_PROPERTY);
            } else {
                System.setProperty(RATE_LIMIT_PROPERTY, prior);
            }
        }
    }

    private static void verify(PGSimpleDataSource source, Path temporary) throws Exception {
        SchemaMigrationRunner.migrate(source);
        var tenants = new JdbcTenantStore(source);
        String tenantId = "rest-catalog-official-" + UUID.randomUUID();
        var quota = new ResourceQuota(1L << 30, 16, 100, 60_000, 1L << 30, 100, 1L << 40, 1L << 40);
        tenants.createTenant(new Tenant(tenantId, "REST catalog official client fixture", TenantStatus.ACTIVE,
                quota, List.of(), List.of(), null, Map.of(), Instant.EPOCH, "test"));
        tenants.addUserToTenant(tenantId, PRINCIPAL, TenantRole.ADMIN);

        var roles = new JdbcRoleStore(source);
        roles.createRole(Role.of(ROLE));
        roles.grantRoleToUser(UserRoleAssignment.of(PRINCIPAL, ROLE));
        new JdbcGrantStore(source).addGrant(PrivilegeGrant.of(ROLE, Privilege.ALL, "CATALOG", "*", null, null, null));

        var jdbc = new CoordinatorBootstrapConfig.MetadataJdbcConfig(
                source.getURL(), source.getUser(), source.getPassword());
        String warehouse = temporary.resolve("warehouse").toString();
        try (var issuer = new SignedOidcIssuer()) {
            var coordinator = new CoordinatorBootstrap(
                    configuration("rest-catalog-official", issuer.uri(), jdbc), temporary.resolve("coordinator"));
            coordinator.start();
            try {
                createTable(coordinator, issuer, warehouse, tenantId);
                assertOfficialClientReads(coordinator, issuer, warehouse);
            } finally {
                coordinator.shutdown();
            }
        }
    }

    private static void createTable(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer, String warehouse,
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

    private static void assertOfficialClientReads(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer,
            String warehouse) throws Exception {
        var identifier = TableIdentifier.of(CATALOG, SCHEMA, TABLE);
        try (RESTCatalog catalog = new RESTCatalog()) {
            catalog.initialize(CATALOG, Map.of(
                    CatalogProperties.URI, "http://127.0.0.1:" + coordinator.getHttpPort(),
                    CatalogProperties.WAREHOUSE_LOCATION, warehouse,
                    "token", issuer.token(AUDIENCE, true),
                    "rest.token-refresh-enabled", "false"));

            assertThat(catalog.listNamespaces()).contains(Namespace.of(CATALOG));
            assertThat(catalog.listNamespaces(Namespace.of(CATALOG))).contains(Namespace.of(CATALOG, SCHEMA));
            assertThat(catalog.namespaceExists(Namespace.of(CATALOG))).isTrue();
            assertThat(catalog.namespaceExists(Namespace.of("absent_catalog"))).isFalse();
            assertThat(catalog.listTables(Namespace.of(CATALOG, SCHEMA))).containsExactly(identifier);
            assertThat(catalog.tableExists(identifier)).isTrue();
            assertThat(catalog.tableExists(TableIdentifier.of(CATALOG, SCHEMA, "absent_table"))).isFalse();

            Table table = catalog.loadTable(identifier);
            assertThat(table.schema().columns()).extracting(Types.NestedField::name).containsExactly("id", "name");
            assertThat(table.schema().findField("id").type()).isEqualTo(Types.LongType.get());
            assertThat(table.spec().isUnpartitioned()).isTrue();

            // The client's own metadata document is the connector's accepted metadata, at the format's own file.
            TableMetadata loaded = ((HasTableOperations) table).operations().current();
            assertThat(loaded.metadataFileLocation()).as("metadata-location")
                    .endsWith(originalMetadataFile(warehouse).getFileName().toString());
            assertThat(loaded.uuid().toString()).as("table-uuid")
                    .isEqualTo(originalTableMetadata(warehouse).get("table-uuid").asText());
            assertThat(loaded.currentSchemaId()).as("current-schema-id")
                    .isEqualTo(originalTableMetadata(warehouse).get("current-schema-id").asInt());

            // Reading the published location back with the client's own file IO proves the document is real.
            TableMetadata reread = TableMetadataParser.read(table.io(), loaded.metadataFileLocation());
            assertThat(reread.uuid()).isEqualTo(loaded.uuid());
            assertThat(reread.currentSchemaId()).isEqualTo(loaded.currentSchemaId());
            assertThat(reread.schema().columns()).extracting(Types.NestedField::name).containsExactly("id", "name");

            // The advertised endpoint set is honest: committing a table is not served, so it is refused
            // by the client itself instead of reaching an unimplemented route.
            assertThatThrownBy(() -> table.updateProperties().set("owner", "data-team").commit())
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("Server does not support endpoint");
        }

        assertOfficialClientClassifiesFailures(coordinator, warehouse, issuer.token(AUDIENCE, true));
    }

    /**
     * Every failure the official client can meet on a served route must be reconstructed from the
     * specification error body; a flat coordinator body would degrade all of these into RESTException.
     */
    private static void assertOfficialClientClassifiesFailures(CoordinatorBootstrap coordinator, String warehouse,
            String token) throws Exception {
        String uri = "http://127.0.0.1:" + coordinator.getHttpPort();
        try (RESTCatalog unauthorized = new RESTCatalog()) {
            // The authentication filter renders the catalog contract for this route as well.
            assertThatThrownBy(() -> unauthorized.initialize(CATALOG, Map.of(
                    CatalogProperties.URI, uri,
                    CatalogProperties.WAREHOUSE_LOCATION, warehouse,
                    "token", "not-a-valid-token",
                    "rest.token-refresh-enabled", "false")))
                    .isInstanceOf(NotAuthorizedException.class);
        }

        try (RESTCatalog catalog = new RESTCatalog()) {
            catalog.initialize(CATALOG, Map.of(
                    CatalogProperties.URI, uri,
                    CatalogProperties.WAREHOUSE_LOCATION, warehouse,
                    "token", token,
                    "rest.token-refresh-enabled", "false"));

            assertThatThrownBy(() -> catalog.loadTable(TableIdentifier.of(CATALOG, SCHEMA, "absent_table")))
                    .isInstanceOf(NoSuchTableException.class);
            assertThatThrownBy(() -> catalog.loadNamespaceMetadata(Namespace.of("absent_catalog")))
                    .isInstanceOf(NoSuchNamespaceException.class);
            assertThatThrownBy(() -> catalog.createNamespace(Namespace.of(CATALOG, SCHEMA)))
                    .isInstanceOf(AlreadyExistsException.class);
            assertThatThrownBy(() -> catalog.dropNamespace(Namespace.of(CATALOG, SCHEMA)))
                    .isInstanceOf(NamespaceNotEmptyException.class);
        }
    }

    /** Reads the format's own metadata file so the published document can be compared to it. */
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

    private static HttpResponse<String> send(CoordinatorBootstrap coordinator, SignedOidcIssuer issuer,
            String method, String path, String body) throws Exception {
        var builder = HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + coordinator.getHttpPort() + path))
                .timeout(Duration.ofSeconds(30))
                .header("Authorization", "Bearer " + issuer.token(AUDIENCE, true));
        if (body == null) {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            builder.header("Content-Type", "application/json")
                    .method(method, HttpRequest.BodyPublishers.ofString(body));
        }
        return HTTP.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static CoordinatorBootstrapConfig configuration(String label, String issuer,
            CoordinatorBootstrapConfig.MetadataJdbcConfig jdbc) {
        var core = new CoordinatorBootstrapConfig.CoreConfig(label + "-" + UUID.randomUUID(), 0,
                CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS, CoordinatorDeploymentRole.QUERY, "127.0.0.1");
        var base = CoordinatorBootstrapConfig.FeatureFlags.allDisabled();
        var flags = new CoordinatorBootstrapConfig.FeatureFlags(false, true, true, false, false,
                false, true, false, false, false, false, false, false,
                base.shuffleMode(), List.of(), base.shuffleProvider(), Map.of());
        var security = new CoordinatorBootstrapConfig.SecurityConfig("OAUTH2",
                "rest-catalog-internal-secret", Map.of("issuerUri", issuer, "audience", AUDIENCE));
        return new CoordinatorBootstrapConfig(core, flags, CoordinatorBootstrapConfig.QueryConfig.defaults(),
                CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), jdbc, security, null);
    }
}
