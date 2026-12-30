package org.pangrova.server.coordinator.http.endpoint.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.client.constants.ApiVersion;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.exception.SchemaNotEmptyException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.SchemaPropertyMutation;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.connector.api.metadata.table.DeclaredPartitionField;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.coordinator.query.task.TaskStatusReceiverContext;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.exception.CatalogAccessDeniedException;
import org.pangrova.metadata.api.exception.CatalogNotFoundException;
import org.pangrova.metadata.api.exception.MetadataException;
import org.pangrova.metadata.api.exception.TableNotFoundException;
import org.pangrova.metadata.api.object.QualifiedTableRef;
import org.pangrova.metadata.api.object.TableMetadata;
import org.pangrova.metadata.api.resolution.CatalogPropertyMutation;
import org.pangrova.metadata.api.resolution.MetadataService;
import org.pangrova.metadata.api.resolution.ResolvedTable;
import org.pangrova.metadata.api.schema.SchemaChange;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.metadata.cache.TieredMetadataCache;
import org.pangrova.metadata.catalog.CatalogMetadata;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.event.MetadataEventDispatcher;
import org.pangrova.metadata.schema.SchemaEvolutionValidator;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal;
import org.pangrova.persistence.security.memory.tenant.InMemoryTenantStore;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.enums.TenantRole;
import org.pangrova.security.api.enums.TenantStatus;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.api.tenant.ResourceQuota;
import org.pangrova.security.api.tenant.Tenant;
import org.pangrova.security.auth.oauth2.OAuth2Authenticator;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.secret.resolution.SecretResolverRegistry;
import org.pangrova.security.tenant.TenantResolver;
import org.pangrova.server.coordinator.http.CoordinatorHttpServer;
import org.pangrova.server.coordinator.http.CoordinatorHttpServerContext;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.testing.testkit.security.mask.EmptyColumnMaskStore;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.testing.testkit.security.policy.StaticGrantStore;
import org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore;
import org.pangrova.types.enums.PangrovaType;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/**
 * REST catalog contract over a real Coordinator HTTP server with real OAuth2 authentication,
 * real tenant resolution and real RBAC decisions.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CatalogRestResourceTest {

    private static final String AUDIENCE = "rest-catalog-tests";
    private static final String TENANT_ID = "rest-catalog-tenant";
    private static final String OTHER_TENANT_ID = "rest-catalog-other-tenant";
    private static final String ROLE = "rest_catalog_admin";
    private static final String ALICE = "alice";
    private static final String BOB = "bob";
    private static final String CAROL = "carol";
    private static final String DAVE = "dave";
    private static final String RATE_LIMIT_PROPERTY = "pangrova.http.max-requests-per-minute";
    private static final String UNIT_SEPARATOR = "%1F";
    private static final String UNPUBLISHED_SCHEMA = "unpublished_schema";
    private static final String CAPABILITY_LESS_CATALOG = "legacy_catalog";
    private static final String CAPABILITY_LESS_SCHEMA = "legacy_schema";

    private static final String ORDERS_UUID = "6f1b0f2a-0c1e-4f2b-9f7a-2b1c3d4e5f60";
    private static final String ORDERS_LOCATION = "s3://bucket/warehouse/test_catalog/default/orders";
    private static final String ORDERS_METADATA =
            "s3://bucket/warehouse/test_catalog/default/orders/metadata/00001-a.metadata.json";
    private static final int ORDERS_SCHEMA_ID = 3;
    private static final int ORDERS_SPEC_ID = 1;

    private final ObjectMapper mapper = JsonMapperFactory.create();
    private final RecordingMetadataService metadata = new RecordingMetadataService();

    private SignedOidcIssuer issuer;
    private OAuth2Authenticator authenticator;
    private AuthenticationManager authenticationManager;
    private CoordinatorHttpServer httpServer;
    private HttpClient httpClient;
    private String baseUrl;
    private String aliceToken;
    private String bobToken;
    private String carolToken;
    private String daveToken;
    private String priorRateLimit;

    @BeforeAll
    void setUp() throws Exception {
        priorRateLimit = System.getProperty(RATE_LIMIT_PROPERTY);
        System.setProperty(RATE_LIMIT_PROPERTY, "100000");
        try {
            issuer = new SignedOidcIssuer();
            authenticator = new OAuth2Authenticator();
            authenticator.init(Map.of("issuerUri", issuer.uri(), "audience", AUDIENCE));
            authenticationManager = new AuthenticationManager(List.of(authenticator));
            aliceToken = issuer.token(AUDIENCE, true, ALICE);
            bobToken = issuer.token(AUDIENCE, true, BOB);
            carolToken = issuer.token(AUDIENCE, true, CAROL);
            daveToken = issuer.token(AUDIENCE, true, DAVE);

            seedMetadata();
            httpServer = catalogServer(metadata);
            httpServer.start();
            baseUrl = "http://127.0.0.1:" + httpServer.getPort();
            httpClient = HttpClient.newHttpClient();
        } catch (Exception | Error failure) {
            try {
                tearDown();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private CoordinatorHttpServer catalogServer(MetadataService service) {
        var taskTracker = new CoordinatorTaskTracker();
        var workerManager = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
        var queryManager = org.pangrova.coordinator.testinfra.StatusOnlyQueryManagerFixture.create(
                workerManager, taskTracker);
        var receiver = new TaskStatusReceiver(TaskStatusReceiverContext.withoutSpeculation(
                queryManager, taskTracker, workerManager, new InMemoryWriteCommitJournal()));

        var context = new CoordinatorHttpServerContext(receiver, null, null, authenticationManager,
                null, null, null, null, null, new CoordinatorHttpServerContext.CatalogRoutes(null, service), null, () -> 1L, null, null, null, null, null,
                null, null, new TenantResolver(tenantStore()), accessControl(), null, null);
        return new CoordinatorHttpServer(0, context);
    }

    @AfterAll
    void tearDown() throws Exception {
        Exception failure = null;
        for (AutoCloseable owner : new AutoCloseable[]{httpServer == null ? null : httpServer::stop,
                authenticationManager == null ? authenticator : authenticationManager, issuer}) {
            if (owner == null) {
                continue;
            }
            try {
                owner.close();
            } catch (Exception cleanup) {
                if (failure == null) {
                    failure = cleanup;
                } else {
                    failure.addSuppressed(cleanup);
                }
            }
        }
        if (priorRateLimit == null) {
            System.clearProperty(RATE_LIMIT_PROPERTY);
        } else {
            System.setProperty(RATE_LIMIT_PROPERTY, priorRateLimit);
        }
        if (failure != null) {
            throw failure;
        }
    }

    // ── Identity, tenant and authorization ──────────────────────────────────────

    @Test
    void unauthenticatedRequestsAreRejected() throws Exception {
        assertThat(get("/v1/namespaces", null).statusCode()).isEqualTo(401);
        assertThat(get("/v1/namespaces/test_catalog/tables", null).statusCode()).isEqualTo(401);
    }

    @Test
    void authenticatedIdentityWithoutActiveTenantIsRejected() throws Exception {
        var response = get("/v1/namespaces/test_catalog", bobToken);
        assertThat(response.statusCode()).isEqualTo(403);
        assertThat(metadata.observations()).noneMatch(observation -> observation.principal().equals(BOB));
    }

    @Test
    void tenantMemberWithoutGrantsIsDenied() throws Exception {
        assertThat(get("/v1/namespaces/test_catalog", carolToken).statusCode()).isEqualTo(403);
        assertThat(get("/v1/namespaces/test_catalog/tables", carolToken).statusCode()).isEqualTo(403);
        assertThat(post("/v1/namespaces", """
                {"namespace":["carol_catalog"],"properties":{"connector":"iceberg"}}""", carolToken).statusCode())
                .isEqualTo(403);
    }

    @Test
    void rootListingHidesCatalogsOutsideTheCallersTenantPolicy() throws Exception {
        var daveRoot = mapper.readTree(get("/v1/namespaces", daveToken).body());
        assertThat(names(daveRoot.get("namespaces")))
                .doesNotContain(List.of("tenant_catalog"))
                .contains(List.of("test_catalog"));

        var aliceRoot = mapper.readTree(get("/v1/namespaces", aliceToken).body());
        assertThat(names(aliceRoot.get("namespaces"))).contains(List.of("tenant_catalog"));
    }

    @Test
    void otherTenantCannotReadOrProbeATenantScopedCatalog() throws Exception {
        var withGrants = get("/v1/namespaces/tenant_catalog", daveToken);
        assertThat(withGrants.statusCode()).as(withGrants.body()).isEqualTo(403);
        assertThat(head("/v1/namespaces/tenant_catalog", daveToken).statusCode()).isEqualTo(403);
        assertThat(get("/v1/namespaces?parent=tenant_catalog", daveToken).statusCode()).isEqualTo(403);
        assertThat(get("/v1/namespaces/tenant_catalog/tables", daveToken).statusCode()).isEqualTo(403);

        assertThat(get("/v1/namespaces/tenant_catalog", aliceToken).statusCode()).isEqualTo(200);
        assertThat(get("/v1/namespaces?parent=tenant_catalog", aliceToken).statusCode()).isEqualTo(200);
    }

    @Test
    void everyOperationRunsUnderTheAuthenticatedTenant() throws Exception {
        int mark = metadata.observations().size();
        assertThat(get("/v1/namespaces", aliceToken).statusCode()).isEqualTo(200);
        assertThat(get("/v1/namespaces/test_catalog", aliceToken).statusCode()).isEqualTo(200);
        assertThat(get("/v1/namespaces/test_catalog/tables", aliceToken).statusCode()).isEqualTo(200);
        assertThat(get("/v1/namespaces/test_catalog/tables/orders", aliceToken).statusCode()).isEqualTo(200);
        assertThat(metadata.observationsSince(mark)).isNotEmpty()
                .allSatisfy(observation -> {
                    assertThat(observation.tenantId()).isEqualTo(TENANT_ID);
                    assertThat(observation.principal()).isEqualTo(ALICE);
                });
    }

    // ── Namespace contract ──────────────────────────────────────────────────────

    @Test
    void configRemainsAvailableToAuthenticatedCallers() throws Exception {
        assertThat(get("/v1/config", aliceToken).statusCode()).isEqualTo(200);
    }

    @Test
    void configAdvertisesExactlyTheServedRoutes() throws Exception {
        var body = mapper.readTree(get("/v1/config", aliceToken).body());
        assertThat(body.get("overrides")).isEmpty();
        assertThat(body.get("defaults")).isEmpty();

        List<String> advertised = new ArrayList<>();
        body.get("endpoints").forEach(endpoint -> advertised.add(endpoint.asText()));
        // Committing a table is not served, so it must stay absent: an official client replaces its
        // own defaults with this list and would otherwise believe the route exists.
        assertThat(advertised).containsExactlyInAnyOrder(
                "GET /v1/{prefix}/namespaces",
                "POST /v1/{prefix}/namespaces",
                "GET /v1/{prefix}/namespaces/{namespace}",
                "HEAD /v1/{prefix}/namespaces/{namespace}",
                "DELETE /v1/{prefix}/namespaces/{namespace}",
                "POST /v1/{prefix}/namespaces/{namespace}/properties",
                "GET /v1/{prefix}/namespaces/{namespace}/tables",
                "POST /v1/{prefix}/namespaces/{namespace}/tables",
                "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}");
    }

    @Test
    void tokenEndpointRejectsEveryGrantInsteadOfIssuingAnUnusableToken() throws Exception {
        var response = postForm("/v1/oauth/tokens",
                "grant_type=client_credentials&client_id=alice&client_secret=secret", aliceToken);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(501);
        var body = mapper.readTree(response.body());
        assertThat(body.get("error").asText()).isEqualTo("unsupported_grant_type");
        assertThat(body.get("error_description").asText()).contains("does not mint catalog access tokens");
    }

    @Test
    void rootListingReturnsCatalogsAndParentListingReturnsSchemas() throws Exception {
        var root = mapper.readTree(get("/v1/namespaces", aliceToken).body());
        assertThat(names(root.get("namespaces"))).contains(List.of("test_catalog"));

        var schemas = mapper.readTree(get("/v1/namespaces?parent=test_catalog", aliceToken).body());
        assertThat(names(schemas.get("namespaces")))
                .contains(List.of("test_catalog", "default"), List.of("test_catalog", "analytics"));

        var below = mapper.readTree(
                get("/v1/namespaces?parent=test_catalog" + UNIT_SEPARATOR + "default", aliceToken).body());
        assertThat(names(below.get("namespaces"))).isEmpty();
    }

    @Test
    void catalogNamespaceCreationRequiresAnExplicitProvider() throws Exception {
        var missing = post("/v1/namespaces", """
                {"namespace":["providerless_catalog"],"properties":{}}""", aliceToken);
        assertThat(missing.statusCode()).isEqualTo(400);
        assertThat(metadata.catalogNames()).doesNotContain("providerless_catalog");

        var absent = post("/v1/namespaces", """
                {"namespace":[],"properties":{}}""", aliceToken);
        assertThat(absent.statusCode()).isEqualTo(400);
    }

    @Test
    void catalogNamespaceCreationIsPersistedAndReadable() throws Exception {
        var created = post("/v1/namespaces", """
                {"namespace":["created_catalog"],"properties":{"connector":"iceberg",
                "warehouse":"s3://bucket/created","allowed-tenants":"%s"}}""".formatted(TENANT_ID), aliceToken);
        assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
        assertThat(mapper.readTree(created.body()).get("namespace").get(0).asText()).isEqualTo("created_catalog");

        var descriptor = metadata.getCatalogDescriptor("created_catalog").orElseThrow();
        assertThat(descriptor.allowedTenants()).containsExactly(TENANT_ID);
        assertThat(descriptor.properties()).doesNotContainKeys("allowed-tenants", "allow-all-tenants");

        var loaded = get("/v1/namespaces/created_catalog", aliceToken);
        assertThat(loaded.statusCode()).isEqualTo(200);
        var properties = mapper.readTree(loaded.body()).get("properties");
        assertThat(properties.get("connector").asText()).isEqualTo("iceberg");
        assertThat(properties.get("warehouse").asText()).isEqualTo("s3://bucket/created");
        assertThat(properties.has("allowed-tenants")).isFalse();

        assertThat(head("/v1/namespaces/created_catalog", aliceToken).statusCode()).isEqualTo(204);
        assertThat(delete("/v1/namespaces/created_catalog", aliceToken).statusCode()).isEqualTo(204);
        assertThat(get("/v1/namespaces/created_catalog", aliceToken).statusCode()).isEqualTo(404);
        assertThat(delete("/v1/namespaces/created_catalog", aliceToken).statusCode()).isEqualTo(404);
    }

    @Test
    void catalogNamespaceCreationRequiresAnExplicitTenantPolicy() throws Exception {
        var undeclared = post("/v1/namespaces", """
                {"namespace":["undeclared_policy_catalog"],"properties":{"connector":"iceberg"}}""", aliceToken);
        assertThat(undeclared.statusCode()).as(undeclared.body()).isEqualTo(400);
        assertThat(undeclared.body()).contains("requires an explicit tenant policy");
        assertThat(metadata.catalogNames()).doesNotContain("undeclared_policy_catalog");

        var both = post("/v1/namespaces", """
                {"namespace":["both_policies_catalog"],"properties":{"connector":"iceberg",
                "allowed-tenants":"%s","allow-all-tenants":"true"}}""".formatted(TENANT_ID), aliceToken);
        assertThat(both.statusCode()).as(both.body()).isEqualTo(400);
        assertThat(metadata.catalogNames()).doesNotContain("both_policies_catalog");

        var notOptedIn = post("/v1/namespaces", """
                {"namespace":["unconfirmed_opt_in_catalog"],"properties":{"connector":"iceberg",
                "allow-all-tenants":"yes"}}""", aliceToken);
        assertThat(notOptedIn.statusCode()).as(notOptedIn.body()).isEqualTo(400);
        assertThat(metadata.catalogNames()).doesNotContain("unconfirmed_opt_in_catalog");

        var duplicateTenant = post("/v1/namespaces", """
                {"namespace":["duplicate_tenant_catalog"],"properties":{"connector":"iceberg",
                "allowed-tenants":"%s,%s"}}""".formatted(TENANT_ID, TENANT_ID), aliceToken);
        assertThat(duplicateTenant.statusCode()).as(duplicateTenant.body()).isEqualTo(400);
        assertThat(metadata.catalogNames()).doesNotContain("duplicate_tenant_catalog");
    }

    @Test
    void catalogNamespaceCreationCanExplicitlyOptIntoEveryTenant() throws Exception {
        var created = post("/v1/namespaces", """
                {"namespace":["all_tenants_catalog"],"properties":{"connector":"iceberg",
                "allow-all-tenants":"true"}}""", aliceToken);
        assertThat(created.statusCode()).as(created.body()).isEqualTo(200);
        var descriptor = metadata.getCatalogDescriptor("all_tenants_catalog").orElseThrow();
        assertThat(descriptor.allowedTenants()).isEmpty();
        assertThat(descriptor.properties()).doesNotContainKey("allow-all-tenants");
    }

    @Test
    void catalogTenantPolicyCannotBeChangedThroughNamespaceProperties() throws Exception {
        var updated = post("/v1/namespaces/test_catalog/properties", """
                {"updates":{"allowed-tenants":"%s"},"removals":[]}""".formatted(TENANT_ID), aliceToken);
        assertThat(updated.statusCode()).as(updated.body()).isEqualTo(400);
        assertThat(updated.body()).contains("fixed at creation");

        var removed = post("/v1/namespaces/test_catalog/properties", """
                {"updates":{},"removals":["allow-all-tenants"]}""", aliceToken);
        assertThat(removed.statusCode()).as(removed.body()).isEqualTo(400);
    }

    @Test
    void schemaNamespaceCreationReportsPersistedPropertiesAndRejectsDuplicates() throws Exception {
        var created = post("/v1/namespaces", """
                {"namespace":["test_catalog","created_schema"],"properties":{"owner":"analytics"}}""", aliceToken);
        assertThat(created.statusCode()).isEqualTo(200);
        assertThat(mapper.readTree(created.body()).get("properties").get("owner").asText())
                .isEqualTo("analytics");
        assertThat(metadata.schemaNames("test_catalog")).contains("created_schema");

        var duplicate = post("/v1/namespaces", """
                {"namespace":["test_catalog","created_schema"],"properties":{"owner":"analytics"}}""", aliceToken);
        assertThat(duplicate.statusCode()).isEqualTo(409);

        var loaded = get("/v1/namespaces/test_catalog" + UNIT_SEPARATOR + "created_schema", aliceToken);
        assertThat(loaded.statusCode()).isEqualTo(200);
        assertThat(mapper.readTree(loaded.body()).get("properties").get("owner").asText())
                .isEqualTo("analytics");
        assertThat(head("/v1/namespaces/test_catalog" + UNIT_SEPARATOR + "created_schema", aliceToken).statusCode())
                .isEqualTo(204);
    }

    @Test
    void schemaNamespaceWithoutPublishedPropertiesReportsNone() throws Exception {
        var created = post("/v1/namespaces", """
                {"namespace":["test_catalog","%s"],"properties":{"owner":"analytics"}}"""
                .formatted(UNPUBLISHED_SCHEMA), aliceToken);
        assertThat(created.statusCode()).isEqualTo(200);
        assertThat(mapper.readTree(created.body()).hasNonNull("properties")).isFalse();

        var loaded = get("/v1/namespaces/test_catalog" + UNIT_SEPARATOR + UNPUBLISHED_SCHEMA, aliceToken);
        assertThat(loaded.statusCode()).isEqualTo(200);
        assertThat(mapper.readTree(loaded.body()).hasNonNull("properties")).isFalse();
    }

    @Test
    void unconfirmedCatalogRegistrationIsNotReportedAsSuccess() throws Exception {
        var created = post("/v1/namespaces", """
                {"namespace":["unconfirmed_catalog"],"properties":{"connector":"iceberg",
                "allowed-tenants":"%s"}}""".formatted(TENANT_ID), aliceToken);
        assertThat(created.statusCode()).isEqualTo(500);
        assertThat(created.body()).contains("Catalog registration could not be confirmed");
        assertThat(metadata.catalogNames()).doesNotContain("unconfirmed_catalog");
    }

    @Test
    void schemaNamespacePropertiesAreMutatedByTheOwningConnector() throws Exception {
        var updated = post("/v1/namespaces/test_catalog" + UNIT_SEPARATOR + "default/properties", """
                {"updates":{"owner":"analytics"},"removals":["absent_key"]}""", aliceToken);
        assertThat(updated.statusCode()).isEqualTo(200);
        var body = mapper.readTree(updated.body());
        assertThat(texts(body.get("updated"))).containsExactly("owner");
        assertThat(texts(body.get("removed"))).isEmpty();
        assertThat(texts(body.get("missing"))).containsExactly("absent_key");

        var properties = mapper.readTree(
                get("/v1/namespaces/test_catalog" + UNIT_SEPARATOR + "default", aliceToken).body()).get("properties");
        assertThat(properties.get("owner").asText()).isEqualTo("analytics");
    }

    @Test
    void schemaNamespaceDropRejectsNonEmptyAndRemovesEmptySchemas() throws Exception {
        var nonEmpty = delete("/v1/namespaces/test_catalog" + UNIT_SEPARATOR + "default", aliceToken);
        assertThat(nonEmpty.statusCode()).isEqualTo(409);
        assertThat(metadata.schemaNames("test_catalog")).contains("default");

        assertThat(delete("/v1/namespaces/test_catalog" + UNIT_SEPARATOR + "empty_schema", aliceToken).statusCode())
                .isEqualTo(204);
        assertThat(metadata.schemaNames("test_catalog")).doesNotContain("empty_schema");
        assertThat(get("/v1/namespaces/test_catalog" + UNIT_SEPARATOR + "empty_schema", aliceToken).statusCode())
                .isEqualTo(404);
        assertThat(delete("/v1/namespaces/test_catalog" + UNIT_SEPARATOR + "empty_schema", aliceToken).statusCode())
                .isEqualTo(404);
    }

    @Test
    void schemaNamespaceWithoutProviderCapabilityStaysUnsupported() throws Exception {
        String path = "/v1/namespaces/" + CAPABILITY_LESS_CATALOG + UNIT_SEPARATOR + CAPABILITY_LESS_SCHEMA;
        assertThat(post("/v1/namespaces", """
                {"namespace":["%s","%s"],"properties":{}}"""
                .formatted(CAPABILITY_LESS_CATALOG, CAPABILITY_LESS_SCHEMA), aliceToken).statusCode())
                .isEqualTo(501);
        assertThat(delete(path, aliceToken).statusCode()).isEqualTo(501);
        assertThat(post(path + "/properties", """
                {"updates":{"owner":"analytics"},"removals":[]}""", aliceToken).statusCode()).isEqualTo(501);
        assertThat(metadata.schemaNames(CAPABILITY_LESS_CATALOG)).contains(CAPABILITY_LESS_SCHEMA);
    }

    @Test
    void absentSchemaNamespaceIsReportedOnlyForTypedAbsence() throws Exception {
        String path = "/v1/namespaces/test_catalog" + UNIT_SEPARATOR + "no_such_schema";
        assertThat(get(path, aliceToken).statusCode()).isEqualTo(404);
        assertThat(head(path, aliceToken).statusCode()).isEqualTo(404);
        assertThat(delete(path, aliceToken).statusCode()).isEqualTo(404);
        assertThat(post(path + "/properties", """
                {"updates":{"owner":"analytics"},"removals":[]}""", aliceToken).statusCode()).isEqualTo(404);
    }

    @Test
    void catalogPropertyUpdatesAndRemovalsAreAppliedByTheOwner() throws Exception {
        var updated = post("/v1/namespaces/test_catalog/properties", """
                {"updates":{"owner":"analytics"},"removals":["warehouse","never_present"]}""", aliceToken);
        assertThat(updated.statusCode()).isEqualTo(200);
        var body = mapper.readTree(updated.body());
        assertThat(texts(body.get("updated"))).containsExactly("owner");
        assertThat(texts(body.get("removed"))).containsExactly("warehouse");
        assertThat(texts(body.get("missing"))).containsExactly("never_present");

        var properties = mapper.readTree(get("/v1/namespaces/test_catalog", aliceToken).body()).get("properties");
        assertThat(properties.get("owner").asText()).isEqualTo("analytics");
        assertThat(properties.hasNonNull("warehouse")).isFalse();
    }

    @Test
    void absentNamespaceIsReportedOnlyForTypedAbsence() throws Exception {
        assertThat(get("/v1/namespaces/no_such_catalog", aliceToken).statusCode()).isEqualTo(404);
        assertThat(head("/v1/namespaces/no_such_catalog", aliceToken).statusCode()).isEqualTo(404);
        assertThat(delete("/v1/namespaces/no_such_catalog", aliceToken).statusCode()).isEqualTo(404);
        assertThat(post("/v1/namespaces/no_such_catalog/properties", """
                {"updates":{"owner":"analytics"},"removals":[]}""", aliceToken).statusCode()).isEqualTo(404);
    }

    @Test
    void namespaceIdentifiersAreValidatedAtTheBoundary() throws Exception {
        assertThat(get("/v1/namespaces/bad$name", aliceToken).statusCode()).isEqualTo(400);
        assertThat(get("/v1/namespaces/a" + UNIT_SEPARATOR + "b" + UNIT_SEPARATOR + "c", aliceToken).statusCode())
                .isEqualTo(400);
        assertThat(post("/v1/namespaces", """
                {"namespace":["a","b","c"],"properties":{}}""", aliceToken).statusCode()).isEqualTo(400);
    }

    // ── Table contract ──────────────────────────────────────────────────────────

    @Test
    void tableListingAddressesExactlyOneSchema() throws Exception {
        var defaults = mapper.readTree(get("/v1/namespaces/test_catalog/tables", aliceToken).body());
        assertThat(tableNames(defaults)).contains("orders").doesNotContain("events", "created_events");

        var analytics = mapper.readTree(
                get("/v1/namespaces/test_catalog" + UNIT_SEPARATOR + "analytics/tables", aliceToken).body());
        assertThat(tableNames(analytics)).contains("events").doesNotContain("orders", "droppable");
    }

    @Test
    void loadTableReturnsTheConnectorProjectionWithoutInventedIdentity() throws Exception {
        var response = get("/v1/namespaces/test_catalog/tables/orders", aliceToken);
        assertThat(response.statusCode()).isEqualTo(200);
        var body = mapper.readTree(response.body());
        // No connector capability publishes the metadata file, so the projection reports none
        // even though the connector's own properties carry a metadata-location key.
        assertThat(body.hasNonNull("metadata-location")).isFalse();
        // This connector publishes no format document, so the Iceberg-shaped field stays absent.
        assertThat(body.hasNonNull("metadata")).isFalse();

        var declared = body.get("pangrova-metadata");
        assertThat(declared.get("formatVersion").asInt()).isEqualTo(2);
        assertThat(declared.get("tableUuid").asText()).isEqualTo(ORDERS_UUID);
        assertThat(declared.get("location").asText()).isEqualTo(ORDERS_LOCATION);

        var fields = declared.get("schemas").get(0).get("fields");
        assertThat(fields).hasSize(2);
        assertThat(fields.get(0).get("id").asInt()).isEqualTo(1);
        assertThat(fields.get(0).get("name").asText()).isEqualTo("id");
        assertThat(fields.get(0).get("type").asText()).isEqualTo("BIGINT");
        assertThat(fields.get(1).get("id").asInt()).isEqualTo(2);
        assertThat(fields.get(1).get("name").asText()).isEqualTo("name");

        // The connector declares these identifiers; the projection reports them instead of regenerating them.
        assertThat(declared.get("schemas").get(0).get("schemaId").asInt()).isEqualTo(ORDERS_SCHEMA_ID);
        assertThat(declared.get("currentSchemaId").asInt()).isEqualTo(ORDERS_SCHEMA_ID);
        assertThat(declared.get("defaultSpecId").asInt()).isEqualTo(ORDERS_SPEC_ID);

        var specs = declared.get("partitionSpecs");
        assertThat(specs).hasSize(1);
        assertThat(specs.get(0).get("specId").asInt()).isEqualTo(ORDERS_SPEC_ID);
        var partitionFields = specs.get(0).get("fields");
        assertThat(partitionFields).hasSize(1);
        assertThat(partitionFields.get(0).get("name").asText()).isEqualTo("name_bucket");
        assertThat(partitionFields.get(0).get("transform").asText()).isEqualTo("bucket[4]");
        assertThat(partitionFields.get(0).get("sourceId").asInt()).isEqualTo(2);
        assertThat(partitionFields.get(0).get("fieldId").asInt()).isEqualTo(1000);
    }

    @Test
    void createdTableIsStoredInTheAddressedSchemaAndReportsOnlyPublishedValues() throws Exception {
        var created = post("/v1/namespaces/test_catalog" + UNIT_SEPARATOR + "analytics/tables", """
                {"name":"created_events","schema":{"type":"struct","fields":[
                  {"id":0,"name":"c1","type":"VARCHAR","required":true}]},
                 "properties":{"owner":"analytics"}}""", aliceToken);
        assertThat(created.statusCode()).isEqualTo(200);

        var body = mapper.readTree(created.body());
        assertThat(body.hasNonNull("metadata-location")).isFalse();
        assertThat(body.hasNonNull("metadata")).isFalse();
        var declared = body.get("pangrova-metadata");
        assertThat(declared.hasNonNull("formatVersion")).isFalse();
        assertThat(declared.hasNonNull("tableUuid")).isFalse();
        assertThat(declared.hasNonNull("location")).isFalse();
        assertThat(declared.get("properties").get("owner").asText()).isEqualTo("analytics");

        var field = declared.get("schemas").get(0).get("fields").get(0);
        assertThat(field.hasNonNull("id")).isFalse();
        assertThat(field.hasNonNull("required")).isFalse();
        assertThat(field.get("name").asText()).isEqualTo("c1");
        assertThat(field.get("type").asText()).isEqualTo("VARCHAR");

        // The created handle publishes no schema or partition spec identity, so none is invented.
        assertThat(declared.get("schemas").get(0).hasNonNull("schemaId")).isFalse();
        assertThat(declared.hasNonNull("currentSchemaId")).isFalse();
        assertThat(declared.hasNonNull("defaultSpecId")).isFalse();
        assertThat(declared.get("partitionSpecs")).isEmpty();

        var analytics = mapper.readTree(
                get("/v1/namespaces/test_catalog" + UNIT_SEPARATOR + "analytics/tables", aliceToken).body());
        assertThat(tableNames(analytics)).contains("events", "created_events");
        var defaults = mapper.readTree(get("/v1/namespaces/test_catalog/tables", aliceToken).body());
        assertThat(tableNames(defaults)).doesNotContain("created_events");
    }

    @Test
    void originalRouterReadsTwoColdCatalogsThroughTheirExactIcebergOwners(@TempDir Path warehouse)
            throws Exception {
        String headCatalog = "cold_head";
        String getCatalog = "cold_get";
        Path headWarehouse = warehouse.resolve(headCatalog);
        Path getWarehouse = warehouse.resolve(getCatalog);
        seedColdIcebergTable(headWarehouse);
        var expected = seedColdIcebergTable(getWarehouse);
        var headOwner = coldIcebergOwner(headCatalog, headWarehouse);
        var getOwner = coldIcebergOwner(getCatalog, getWarehouse);
        var deploymentStore = frozenCatalogs(Map.of(headCatalog, headOwner, getCatalog, getOwner));
        var opened = new CopyOnWriteArrayList<CatalogDescriptor>();
        var plugins = new PluginConnectorHandleFactory(ConnectorFactory.class.getClassLoader(),
                new SecretResolverRegistry(), ignored -> Optional.empty());
        try (AutoCloseable closePlugins = plugins::shutdown; var events = new MetadataEventDispatcher()) {
            var registry = new CatalogRegistry(memoryTableStores(), deploymentStore, descriptor -> {
                var handle = plugins.create(descriptor);
                opened.add(handle.getDescriptor());
                return handle;
            }, null, events);
            try (AutoCloseable closeRegistry = registry::shutdown) {
                var service = new CatalogMetadata(registry, new TieredMetadataCache(), events,
                        new SchemaEvolutionValidator());
                var coldServer = catalogServer(service);
                try (AutoCloseable closeServer = coldServer::stop) {
                    coldServer.start();
                    String endpoint = "http://127.0.0.1:" + coldServer.getPort();
                    String headPath = coldTablePath(headCatalog);
                    String getPath = coldTablePath(getCatalog);
                    assertThat(registry.listCatalogNames()).isEmpty();
                    assertThat(sendTo(endpoint, "HEAD", headPath, null, carolToken).statusCode()).isEqualTo(403);
                    assertThat(sendTo(endpoint, "GET", getPath, null, carolToken).statusCode()).isEqualTo(403);
                    assertThat(opened).isEmpty();
                    assertThat(registry.listCatalogNames()).isEmpty();

                    assertThat(sendTo(endpoint, "HEAD", headPath, null, aliceToken).statusCode()).isEqualTo(204);
                    assertThat(opened).containsExactly(headOwner);
                    assertThat(registry.listCatalogNames()).containsExactly(headCatalog);

                    var response = sendTo(endpoint, "GET", getPath, null, aliceToken);
                    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
                    var body = mapper.readTree(response.body());
                    assertThat(body.path("metadata").path("table-uuid").asText())
                            .isEqualTo(expected.uuid().toString());
                    assertThat(body.path("metadata-location").asText()).isEqualTo(expected.metadataFileLocation());
                    assertThat(opened).containsExactly(headOwner, getOwner);
                    assertThat(registry.listCatalogNames()).containsExactlyInAnyOrder(headCatalog, getCatalog);
                }
            }
        }
    }

    private static String coldTablePath(String catalog) {
        return "/v1/namespaces/" + catalog + UNIT_SEPARATOR + "analytics/tables/events";
    }

    private static org.apache.iceberg.TableMetadata seedColdIcebergTable(Path warehouse) throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            var namespace = Namespace.of("analytics");
            catalog.createNamespace(namespace);
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
            var table = catalog.createTable(TableIdentifier.of(namespace, "events"), schema,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            return ((HasTableOperations) table).operations().current();
        }
    }

    private static CatalogDescriptor coldIcebergOwner(String name, Path warehouse) {
        return new CatalogDescriptor(name, CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                Map.of("type", "hadoop", "warehouse", warehouse.toString()), "", Set.of(TENANT_ID));
    }

    private static CatalogDeploymentRepository frozenCatalogs(Map<String, CatalogDescriptor> source) {
        var descriptors = Map.copyOf(source);
        return new CatalogDeploymentRepository() {
            @Override
            public void saveCatalogDescriptor(CatalogDescriptor descriptor) {
                throw new UnsupportedOperationException("Read-only fixture");
            }

            @Override
            public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
                return Optional.ofNullable(descriptors.get(name));
            }

            @Override
            public Optional<CatalogDescriptor> findCatalogDescriptorRevision(String name, String id, long revision) {
                return getCatalogDescriptor(name).filter(owner -> owner.incarnationId().equals(id)
                        && owner.revision() == revision);
            }

            @Override
            public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
                throw new UnsupportedOperationException("Read-only fixture");
            }

            @Override
            public List<CatalogDescriptor> listAllCatalogDescriptors() {
                return List.copyOf(descriptors.values());
            }
        };
    }

    @Test
    void tableLookupsOnlyReportTypedAbsence() throws Exception {
        for (String method : List.of("GET", "HEAD")) {
            assertThat(lookupTable(method, "test_catalog", "missing").statusCode()).isEqualTo(404);
            assertThat(lookupTable(method, "missing_catalog", "present").statusCode()).isEqualTo(404);
        }
    }

    @Test
    void tableLookupsPreserveAuthorizationFailures() throws Exception {
        for (String method : List.of("GET", "HEAD")) {
            assertThat(lookupTable(method, "test_catalog", "denied").statusCode()).isEqualTo(403);
            assertThat(lookupTable(method, "test_catalog", "catalog_denied").statusCode()).isEqualTo(403);
        }
    }

    @Test
    void tableLookupsDoNotHideUnconfirmedMetadata() throws Exception {
        for (String method : List.of("GET", "HEAD")) {
            assertThat(lookupTable(method, "test_catalog", "unconfirmed").statusCode()).isEqualTo(500);
            assertThat(lookupTable(method, "test_catalog", "unclassified").statusCode()).isEqualTo(500);
        }
    }

    @Test
    void existingTableIsDroppedAndAbsentTableIsNotFound() throws Exception {
        assertThat(head("/v1/namespaces/test_catalog/tables/droppable", aliceToken).statusCode()).isEqualTo(204);
        assertThat(delete("/v1/namespaces/test_catalog/tables/droppable", aliceToken).statusCode()).isEqualTo(204);
        assertThat(head("/v1/namespaces/test_catalog/tables/droppable", aliceToken).statusCode()).isEqualTo(404);
        assertThat(delete("/v1/namespaces/test_catalog/tables/droppable", aliceToken).statusCode()).isEqualTo(404);
        assertThat(delete("/v1/namespaces/missing_catalog/tables/present", aliceToken).statusCode()).isEqualTo(404);
    }

    @Test
    void unconfirmedOrDeniedTableDropIsNotReportedAsSuccess() throws Exception {
        var unconfirmed = delete("/v1/namespaces/test_catalog/tables/unconfirmed", aliceToken);
        assertThat(unconfirmed.statusCode()).isEqualTo(500);
        assertThat(unconfirmed.body()).contains("DROP TABLE could not be confirmed");
        assertThat(delete("/v1/namespaces/test_catalog/tables/unclassified", aliceToken).statusCode())
                .isEqualTo(500);
        assertThat(delete("/v1/namespaces/test_catalog/tables/denied", aliceToken).statusCode()).isEqualTo(403);
    }

    @Test
    void viewListingIsReportedAsUnsupportedInsteadOfAnEmptySuccess() throws Exception {
        assertIcebergError(get("/v1/namespaces/test_catalog/views", aliceToken),
                501, "UnsupportedOperationException");
        assertIcebergError(get("/v1/namespaces/no_such_catalog/views", aliceToken),
                501, "UnsupportedOperationException");
        assertIcebergError(get("/v1/namespaces/test_catalog/views", bobToken),
                403, "ForbiddenException");
    }

    // ── Error contract ──────────────────────────────────────────────────────────

    @Test
    void everyCatalogFailureUsesTheIcebergErrorBody() throws Exception {
        assertIcebergError(get("/v1/namespaces", null), 401, "NotAuthorizedException");
        assertIcebergError(get("/v1/namespaces/test_catalog", bobToken), 403, "ForbiddenException");
        assertIcebergError(get("/v1/namespaces/test_catalog/tables/denied", aliceToken), 403, "ForbiddenException");
        assertIcebergError(get("/v1/namespaces/bad$name", aliceToken), 400, "IllegalArgumentException");
        assertIcebergError(post("/v1/namespaces", """
                {"namespace":[],"properties":{}}""", aliceToken), 400, "BadRequestException");
        assertIcebergError(get("/v1/namespaces/no_such_catalog", aliceToken), 404, "NoSuchNamespaceException");
        assertIcebergError(get("/v1/namespaces/test_catalog/tables/missing", aliceToken),
                404, "NoSuchTableException");
        assertIcebergError(post("/v1/namespaces", """
                {"namespace":["test_catalog","default"],"properties":{}}""", aliceToken),
                409, "AlreadyExistsException");
        assertIcebergError(delete("/v1/namespaces/test_catalog" + UNIT_SEPARATOR + "default", aliceToken),
                409, "NamespaceNotEmptyException");
        assertIcebergError(delete("/v1/namespaces/" + CAPABILITY_LESS_CATALOG + UNIT_SEPARATOR
                + CAPABILITY_LESS_SCHEMA, aliceToken), 501, "UnsupportedOperationException");
        assertIcebergError(post("/v1/namespaces", """
                {"namespace":["unconfirmed_catalog"],"properties":{"connector":"iceberg",
                "allowed-tenants":"%s"}}""".formatted(TENANT_ID), aliceToken),
                500, "ServiceFailureException");
    }

    @Test
    void unservedCatalogMethodKeepsItsProtocolHeadersAndUsesTheIcebergErrorBody() throws Exception {
        var response = post("/v1/namespaces/test_catalog/tables/orders", "{}", aliceToken);
        assertIcebergError(response, 405, "RESTException");
        assertThat(response.headers().firstValue("Allow")).isPresent();
    }

    @Test
    void rejectedApiVersionOnACatalogRouteUsesTheIcebergErrorBody() throws Exception {
        var request = HttpRequest.newBuilder(URI.create(baseUrl + "/v1/namespaces"))
                .header("Accept", "application/json")
                .header(ApiVersion.HEADER_NAME, String.valueOf(ApiVersion.CURRENT + 1))
                .header("Authorization", "Bearer " + aliceToken)
                .GET()
                .build();
        assertIcebergError(httpClient.send(request, HttpResponse.BodyHandlers.ofString()), 422, "RESTException");
    }

    @Test
    void nonCatalogFailuresKeepTheFlatCoordinatorBody() throws Exception {
        var response = postForm("/v1/oauth/tokens", "grant_type=client_credentials", null);
        assertThat(response.statusCode()).as(response.body()).isEqualTo(401);
        var body = mapper.readTree(response.body());
        assertThat(body.has("error")).isFalse();
        assertThat(body.get("error_code").asText()).isEqualTo("UNAUTHORIZED");
        assertThat(body.get("error_type").asText()).isEqualTo("UNAUTHORIZED");
    }

    private void assertIcebergError(HttpResponse<String> response, int status, String type) throws Exception {
        assertThat(response.statusCode()).as(response.body()).isEqualTo(status);
        var body = mapper.readTree(response.body());
        assertThat(body.size()).as("the body carries exactly the specification error object").isEqualTo(1);
        var error = body.get("error");
        assertThat(error).isNotNull();
        assertThat(error.get("code").asInt()).isEqualTo(status);
        assertThat(error.get("type").asText()).isEqualTo(type);
        assertThat(error.get("message").asText()).isNotBlank();
    }

    // ── Fixtures ────────────────────────────────────────────────────────────────

    private void seedMetadata() {
        metadata.seedCatalog("test_catalog", Map.of(
                "connector", "iceberg",
                "warehouse", "s3://bucket/warehouse",
                "format-version", "2"));
        metadata.seedSchema("test_catalog", "default");
        metadata.seedSchema("test_catalog", "analytics");
        metadata.seedSchema("test_catalog", "empty_schema");
        metadata.seedCatalog("tenant_catalog", Map.of("connector", "iceberg"), Set.of(TENANT_ID));
        metadata.seedSchema("tenant_catalog", "default");
        metadata.seedCatalogWithoutSchemaCapability(CAPABILITY_LESS_CATALOG, Map.of("connector", "iceberg"));
        metadata.seedSchema(CAPABILITY_LESS_CATALOG, CAPABILITY_LESS_SCHEMA);
        metadata.seedTable("test_catalog", "default", "orders",
                List.of(new Column("id", PangrovaType.BIGINT, OptionalInt.of(1)),
                        new Column("name", PangrovaType.VARCHAR, OptionalInt.of(2))),
                Map.of("metadata-location", ORDERS_METADATA),
                Optional.of(new TableIdentity("ICEBERG", ORDERS_UUID, ORDERS_LOCATION, "schema-fingerprint")),
                OptionalInt.of(2),
                OptionalInt.of(ORDERS_SCHEMA_ID),
                OptionalInt.of(ORDERS_SPEC_ID),
                List.of(new DeclaredPartitionField(2, 1000, "name_bucket", "bucket[4]")));
        metadata.seedTable("test_catalog", "default", "droppable",
                List.of(new Column("id", PangrovaType.BIGINT, OptionalInt.of(1))), Map.of());
        metadata.seedTable("test_catalog", "analytics", "events",
                List.of(new Column("id", PangrovaType.BIGINT, OptionalInt.of(1))), Map.of());
    }

    private static InMemoryTenantStore tenantStore() {
        var store = new InMemoryTenantStore();
        var quota = new ResourceQuota(1L << 30, 16, 100, 60_000, 1L << 30, 100, 1L << 40, 1L << 40);
        store.createTenant(new Tenant(TENANT_ID, "REST catalog fixture", TenantStatus.ACTIVE, quota,
                List.of(), List.of(), null, Map.of(), Instant.EPOCH, "test"));
        store.createTenant(new Tenant(OTHER_TENANT_ID, "Other tenant", TenantStatus.ACTIVE, quota,
                List.of(), List.of(), null, Map.of(), Instant.EPOCH, "test"));
        store.addUserToTenant(TENANT_ID, ALICE, TenantRole.ADMIN);
        store.addUserToTenant(TENANT_ID, CAROL, TenantRole.MEMBER);
        store.addUserToTenant(OTHER_TENANT_ID, DAVE, TenantRole.MEMBER);
        return store;
    }

    private static DynamicRbacAccessControl accessControl() {
        var roles = new InMemoryRoleStore();
        roles.createRole(Role.of(ROLE));
        roles.grantRoleToUser(UserRoleAssignment.of(ALICE, ROLE));
        roles.grantRoleToUser(UserRoleAssignment.of(DAVE, ROLE));
        var grants = new StaticGrantStore(List.of(
                PrivilegeGrant.of(ROLE, Privilege.ALL, "CATALOG", "*", null, null, null)));
        return new DynamicRbacAccessControl(grants, roles,
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new EmptyColumnMaskStore()));
    }

    // ── HTTP helpers ────────────────────────────────────────────────────────────

    private HttpResponse<String> lookupTable(String method, String catalog, String table) throws Exception {
        return send(method, "/v1/namespaces/" + catalog + "/tables/" + table, null, aliceToken);
    }

    private HttpResponse<String> get(String path, String token) throws Exception {
        return send("GET", path, null, token);
    }

    private HttpResponse<String> head(String path, String token) throws Exception {
        return send("HEAD", path, null, token);
    }

    private HttpResponse<String> delete(String path, String token) throws Exception {
        return send("DELETE", path, null, token);
    }

    private HttpResponse<String> post(String path, String body, String token) throws Exception {
        return send("POST", path, body, token);
    }

    private HttpResponse<String> postForm(String path, String form, String token) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create(baseUrl + path))
                .method("POST", HttpRequest.BodyPublishers.ofString(form))
                .header("Accept", "application/json")
                .header("Content-Type", "application/x-www-form-urlencoded");
        if (token != null) {
            builder.header("Authorization", "Bearer " + token);
        }
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> send(String method, String path, String body, String token) throws Exception {
        return sendTo(baseUrl, method, path, body, token);
    }

    private HttpResponse<String> sendTo(String endpoint, String method, String path, String body, String token)
            throws Exception {
        var builder = HttpRequest.newBuilder(URI.create(endpoint + path))
                .method(method, body == null
                        ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body))
                .header("Accept", "application/json");
        if (body != null) {
            builder.header("Content-Type", "application/json");
        }
        if (token != null) {
            builder.header("Authorization", "Bearer " + token);
        }
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static List<List<String>> names(JsonNode array) {
        List<List<String>> values = new ArrayList<>();
        array.forEach(element -> {
            List<String> levels = new ArrayList<>();
            element.forEach(level -> levels.add(level.asText()));
            values.add(List.copyOf(levels));
        });
        return values;
    }

    private static List<String> texts(JsonNode array) {
        List<String> values = new ArrayList<>();
        array.forEach(element -> values.add(element.asText()));
        return values;
    }

    private static List<String> tableNames(JsonNode body) {
        List<String> values = new ArrayList<>();
        body.get("identifiers").forEach(identifier -> values.add(identifier.get("name").asText()));
        return values;
    }

    // ── Stateful metadata owner ─────────────────────────────────────────────────

    private record Observation(String principal, String tenantId, String catalog, String schema) {}

    private record StubTableHandle(String catalog, String schema, String table, OptionalInt formatVersion,
            OptionalInt schemaId, OptionalInt partitionSpecId, List<DeclaredPartitionField> partitionFields)
            implements ConnectorTableHandle {
        @Override
        public OptionalInt declaredFormatVersion() {
            return formatVersion;
        }

        @Override
        public OptionalInt declaredSchemaId() {
            return schemaId;
        }

        @Override
        public OptionalInt declaredPartitionSpecId() {
            return partitionSpecId;
        }

        @Override
        public List<DeclaredPartitionField> declaredPartitionFields() {
            return partitionFields;
        }
    }

    private static final class RecordingMetadataService implements MetadataService {
        private final Map<String, CatalogDescriptor> catalogs = new LinkedHashMap<>();
        private final Map<String, LinkedHashSet<String>> schemas = new LinkedHashMap<>();
        private final Map<String, Map<String, String>> schemaProperties = new LinkedHashMap<>();
        private final Set<String> schemasWithoutPublishedProperties = new LinkedHashSet<>();
        private final Set<String> catalogsWithoutSchemaCapability = new LinkedHashSet<>();
        private final Map<String, ResolvedTable> tables = new LinkedHashMap<>();
        private final List<Observation> observations = Collections.synchronizedList(new ArrayList<>());

        void seedCatalog(String name, Map<String, String> properties) {
            seedCatalog(name, properties, Set.of());
        }

        void seedCatalog(String name, Map<String, String> properties, Set<String> allowedTenants) {
            catalogs.put(name, new CatalogDescriptor(name, CatalogType.CONNECTOR,
                    properties.getOrDefault("connector", "iceberg"), CatalogState.ACTIVE, properties, "",
                    allowedTenants));
            schemas.put(name, new LinkedHashSet<>());
        }

        void seedSchema(String catalog, String schema) {
            schemas.get(catalog).add(schema);
            schemaProperties.put(schemaKey(catalog, schema), new LinkedHashMap<>());
        }

        /** Seeds a catalog whose provider has no schema creation, removal or property capability. */
        void seedCatalogWithoutSchemaCapability(String name, Map<String, String> properties) {
            seedCatalog(name, properties);
            catalogsWithoutSchemaCapability.add(name);
        }

        void seedTable(String catalog, String schema, String table, List<Column> columns,
                Map<String, String> properties) {
            seedTable(catalog, schema, table, columns, properties, Optional.empty(), OptionalInt.empty());
        }

        void seedTable(String catalog, String schema, String table, List<Column> columns,
                Map<String, String> properties, Optional<TableIdentity> identity, OptionalInt formatVersion) {
            seedTable(catalog, schema, table, columns, properties, identity, formatVersion,
                    OptionalInt.empty(), OptionalInt.empty(), List.of());
        }

        void seedTable(String catalog, String schema, String table, List<Column> columns,
                Map<String, String> properties, Optional<TableIdentity> identity, OptionalInt formatVersion,
                OptionalInt schemaId, OptionalInt partitionSpecId, List<DeclaredPartitionField> partitionFields) {
            tables.put(key(catalog, schema, table), new ResolvedTable(
                    new QualifiedTableRef(catalog, schema, table),
                    new StubTableHandle(catalog, schema, table, formatVersion, schemaId, partitionSpecId,
                            partitionFields),
                    new ConnectorTableMetadata(new SchemaTableName(schema, table),
                            columns.stream().map(Column::name).toList(), columns, properties, identity),
                    TableStatistics.UNKNOWN, OwnershipMode.MANAGED,
                    Optional.of(UUID.randomUUID()), Optional.of("v1"), 1L));
        }

        List<String> catalogNames() {
            return List.copyOf(catalogs.keySet());
        }

        List<String> schemaNames(String catalog) {
            return List.copyOf(schemas.get(catalog));
        }

        List<Observation> observations() {
            synchronized (observations) {
                return List.copyOf(observations);
            }
        }

        List<Observation> observationsSince(int mark) {
            return observations().subList(Math.min(mark, observations().size()), observations().size());
        }

        @Override
        public void createCatalog(MetadataSessionContext session, CatalogDescriptor descriptor) {
            observe(session, descriptor.name(), null);
            if (catalogs.containsKey(descriptor.name())) {
                throw new IllegalStateException("Catalog already registered: " + descriptor.name());
            }
            if ("unconfirmed_catalog".equals(descriptor.name())) {
                return;
            }
            catalogs.put(descriptor.name(), descriptor);
            schemas.put(descriptor.name(), new LinkedHashSet<>());
        }

        @Override
        public void dropCatalog(MetadataSessionContext session, String catalogName, boolean cascade) {
            observe(session, catalogName, null);
            if (catalogs.remove(catalogName) == null) {
                throw new CatalogNotFoundException("Catalog not found: " + catalogName);
            }
            schemas.remove(catalogName);
            schemaProperties.keySet().removeIf(key -> key.startsWith(catalogName + "\u0000"));
            schemasWithoutPublishedProperties.removeIf(key -> key.startsWith(catalogName + "\u0000"));
            catalogsWithoutSchemaCapability.remove(catalogName);
            tables.keySet().removeIf(key -> key.startsWith(catalogName + "\u0000"));
        }

        @Override
        public List<String> listCatalogs(MetadataSessionContext session) {
            observe(session, null, null);
            return List.copyOf(catalogs.keySet());
        }

        @Override
        public List<String> listDurableCatalogs(MetadataSessionContext session) {
            observe(session, null, null);
            return List.copyOf(catalogs.keySet());
        }

        @Override
        public Optional<CatalogDescriptor> getCatalogDescriptor(String catalogName) {
            return Optional.ofNullable(catalogs.get(catalogName));
        }

        @Override
        public Optional<CatalogDescriptor> findCatalogDescriptorRevision(
                String catalogName, String incarnationId, long revision) {
            throw new UnsupportedOperationException("Fixture does not provide deployment history");
        }

        @Override
        public List<String> listSchemas(MetadataSessionContext session, String catalogName) {
            observe(session, catalogName, null);
            requireCatalog(catalogName);
            return List.copyOf(schemas.get(catalogName));
        }

        @Override
        public List<SchemaTableName> listTables(
                MetadataSessionContext session, String catalogName, String schemaName) {
            observe(session, catalogName, schemaName);
            requireCatalog(catalogName);
            return tables.entrySet().stream()
                    .filter(entry -> entry.getValue().tableRef().catalog().equals(catalogName)
                            && entry.getValue().tableRef().schema().equals(schemaName))
                    .map(entry -> new SchemaTableName(schemaName, entry.getValue().tableRef().table()))
                    .toList();
        }

        @Override
        public void createSchema(MetadataSessionContext session, String catalogName, String schemaName,
                Map<String, String> properties) {
            observe(session, catalogName, schemaName);
            requireCatalog(catalogName);
            if (catalogsWithoutSchemaCapability.contains(catalogName)) {
                throw new UnsupportedOperationException("createSchema not supported");
            }
            if (!schemas.get(catalogName).add(schemaName)) {
                throw new SchemaAlreadyExistsException(schemaName);
            }
            if (UNPUBLISHED_SCHEMA.equals(schemaName)) {
                schemasWithoutPublishedProperties.add(schemaKey(catalogName, schemaName));
                return;
            }
            schemaProperties.put(schemaKey(catalogName, schemaName), new LinkedHashMap<>(properties));
        }

        @Override
        public void dropSchema(MetadataSessionContext session, String catalogName, String schemaName) {
            observe(session, catalogName, schemaName);
            requireCatalog(catalogName);
            if (catalogsWithoutSchemaCapability.contains(catalogName)) {
                throw new UnsupportedOperationException("dropSchema not supported");
            }
            if (!schemas.get(catalogName).contains(schemaName)) {
                throw new SchemaNotFoundException(schemaName);
            }
            String prefix = schemaKey(catalogName, schemaName) + "\u0000";
            if (tables.keySet().stream().anyMatch(key -> key.startsWith(prefix))) {
                throw new SchemaNotEmptyException(schemaName);
            }
            schemas.get(catalogName).remove(schemaName);
            schemaProperties.remove(schemaKey(catalogName, schemaName));
            schemasWithoutPublishedProperties.remove(schemaKey(catalogName, schemaName));
        }

        @Override
        public Optional<Map<String, String>> schemaProperties(
                MetadataSessionContext session, String catalogName, String schemaName) {
            observe(session, catalogName, schemaName);
            requireCatalog(catalogName);
            if (!schemas.get(catalogName).contains(schemaName)) {
                throw new SchemaNotFoundException(schemaName);
            }
            if (schemasWithoutPublishedProperties.contains(schemaKey(catalogName, schemaName))) {
                return Optional.empty();
            }
            return Optional.of(Map.copyOf(
                    schemaProperties.getOrDefault(schemaKey(catalogName, schemaName), Map.of())));
        }

        @Override
        public SchemaPropertyMutation alterSchemaProperties(MetadataSessionContext session, String catalogName,
                String schemaName, Map<String, String> updates, List<String> removals) {
            observe(session, catalogName, schemaName);
            requireCatalog(catalogName);
            if (catalogsWithoutSchemaCapability.contains(catalogName)) {
                throw new UnsupportedOperationException("alterSchemaProperties not supported");
            }
            if (!schemas.get(catalogName).contains(schemaName)) {
                throw new SchemaNotFoundException(schemaName);
            }
            Map<String, String> properties = schemaProperties.computeIfAbsent(
                    schemaKey(catalogName, schemaName), ignored -> new LinkedHashMap<>());
            List<String> updated = new ArrayList<>();
            updates.forEach((key, value) -> {
                properties.put(key, value);
                updated.add(key);
            });
            List<String> removed = new ArrayList<>();
            List<String> missing = new ArrayList<>();
            removals.forEach(key -> {
                if (properties.remove(key) == null) {
                    missing.add(key);
                } else {
                    removed.add(key);
                }
            });
            return new SchemaPropertyMutation(updated, removed, missing);
        }

        @Override
        public CatalogPropertyMutation alterCatalogProperties(MetadataSessionContext session, String catalogName,
                Map<String, String> updates, List<String> removals) {
            observe(session, catalogName, null);
            var existing = catalogs.get(catalogName);
            if (existing == null) {
                throw new CatalogNotFoundException("Catalog not found: " + catalogName);
            }
            Map<String, String> properties = new LinkedHashMap<>(existing.properties());
            List<String> updated = new ArrayList<>();
            updates.forEach((key, value) -> {
                properties.put(key, value);
                updated.add(key);
            });
            List<String> removed = new ArrayList<>();
            List<String> missing = new ArrayList<>();
            removals.forEach(key -> {
                if (properties.remove(key) == null) {
                    missing.add(key);
                } else {
                    removed.add(key);
                }
            });
            catalogs.put(catalogName, new CatalogDescriptor(existing.name(), existing.type(), existing.provider(),
                    existing.state(), properties, existing.comment(), existing.allowedTenants(),
                    existing.incarnationId(), existing.revision() + 1, existing.deploymentUse()));
            return new CatalogPropertyMutation(updated, removed, missing);
        }

        @Override
        public ResolvedTable resolveTable(MetadataSessionContext session, QualifiedTableRef tableRef) {
            observe(session, tableRef.catalog(), tableRef.schema());
            requireCatalog(tableRef.catalog());
            switch (tableRef.table()) {
                case "unconfirmed" -> throw new ConnectorException(
                        PangrovaErrorCode.CONNECTOR_DDL_FAILED, "Connector outcome unavailable");
                case "unclassified" -> throw new MetadataException(
                        PangrovaErrorCode.METADATA_TABLE_NOT_FOUND, "Unclassified metadata failure");
                case "denied" -> throw new AccessDeniedException("Table lookup denied");
                case "catalog_denied" -> throw new CatalogAccessDeniedException("Catalog is not accessible");
                default -> { }
            }
            ResolvedTable resolved = tables.get(key(tableRef.catalog(), tableRef.schema(), tableRef.table()));
            if (resolved == null) {
                throw new TableNotFoundException("Table not found: " + tableRef);
            }
            return resolved;
        }

        @Override
        public void createTable(MetadataSessionContext session, QualifiedTableRef tableRef, TableMetadata declared) {
            observe(session, tableRef.catalog(), tableRef.schema());
            requireCatalog(tableRef.catalog());
            if (tables.containsKey(key(tableRef.catalog(), tableRef.schema(), tableRef.table()))) {
                throw new IllegalStateException("Table already exists: " + tableRef);
            }
            List<Column> columns = declared.columns().stream()
                    .map(column -> new Column(column.name(), toPangrovaType(column.type().baseType())))
                    .toList();
            seedTable(tableRef.catalog(), tableRef.schema(), tableRef.table(), columns, declared.properties());
        }

        @Override
        public void dropTable(MetadataSessionContext session, QualifiedTableRef tableRef) {
            observe(session, tableRef.catalog(), tableRef.schema());
            requireCatalog(tableRef.catalog());
            switch (tableRef.table()) {
                case "unconfirmed" -> throw new ConnectorException(
                        PangrovaErrorCode.CONNECTOR_DDL_FAILED, "Connector outcome unavailable");
                case "unclassified" -> throw new MetadataException(
                        PangrovaErrorCode.METADATA_TABLE_NOT_FOUND, "Unclassified metadata failure");
                case "denied" -> throw new AccessDeniedException("Table drop denied");
                default -> { }
            }
            if (tables.remove(key(tableRef.catalog(), tableRef.schema(), tableRef.table())) == null) {
                throw new TableNotFoundException("Table not found: " + tableRef);
            }
        }

        @Override
        public void alterTable(MetadataSessionContext session, QualifiedTableRef tableRef, List<SchemaChange> changes) {
            throw new UnsupportedOperationException("Fixture does not alter tables");
        }

        @Override
        public void beginQuery(MetadataSessionContext session) {
            throw new UnsupportedOperationException("REST catalog must not open a metadata transaction");
        }

        @Override
        public void cleanupQuery(org.pangrova.connector.api.query.ConnectorQueryAuthority authority) {
            throw new UnsupportedOperationException("REST catalog must not close a metadata transaction");
        }

        private void requireCatalog(String catalogName) {
            if (!catalogs.containsKey(catalogName)) {
                throw new CatalogNotFoundException("Catalog not found: " + catalogName);
            }
        }

        private void observe(MetadataSessionContext session, String catalog, String schema) {
            observations.add(new Observation(session.user(), session.tenantId(), catalog, schema));
        }

        private static String key(String catalog, String schema, String table) {
            return catalog + "\u0000" + schema + "\u0000" + table;
        }

        private static String schemaKey(String catalog, String schema) {
            return catalog + "\u0000" + schema;
        }

        private static PangrovaType toPangrovaType(String baseType) {
            try {
                return PangrovaType.valueOf(baseType.toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException unknown) {
                return PangrovaType.UNKNOWN;
            }
        }
    }
}
