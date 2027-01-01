package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.feature.DurableFeatureExportService;
import org.pangrova.coordinator.feature.FeatureViewMetadataTasks;
import org.pangrova.coordinator.feature.FeatureViewStatementService;
import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;


import org.pangrova.coordinator.metadata.TestMetadataBootstrap;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.pangrova.coordinator.testinfra.QueryManagerTestContexts;
import org.pangrova.query.api.enums.QueryState;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.coordinator.generation.SnapshotGenerationSplitPlanner;
import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.coordinator.metadata.PluginConnectorHandleFactory;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.coordinator.query.security.AccessControlEnforcer;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.ai.control.feature.FeatureCatalogStore.FeatureViewId;
import org.pangrova.coordinator.testinfra.TestCatalogDeployments;
import org.pangrova.parser.api.ast.Statement;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.security.ColumnMaskApplier;
import org.pangrova.planner.security.RowFilterApplier;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.api.mask.ColumnMask;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.api.rowfilter.RowPolicy;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.security.secret.resolution.SecretResolverRegistry;
import org.pangrova.testing.testkit.security.policy.MutableGrantStore;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.security.api.identity.UserIdentity;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** SQL feature declarations over SDK sources, current policies and the MetaServer publication epoch. */
class FeatureViewSqlIntegrationTest {
    private static final String TENANT = "tenant-a";
    private static final UserIdentity USER = new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH);
    @TempDir Path warehouse;
    private MetaFileFixture meta;
    private com.sun.net.httpserver.HttpServer endpoint;
    private MetaFeatureCatalog features;
    private MetadataBootstrap metadata;
    private PluginConnectorHandleFactory connectorFactory;
    private SqlCompiler compiler;
    private RemoteTaskDispatcher transport;
    private QueryDispatcher queryDispatcher;
    private QueryManager queryManager;
    private CoordinatorTaskTracker taskTracker;
    private int statementNumber;
    private final AtomicReference<StatementResult> completed = new AtomicReference<>();
    private final AtomicReference<AuthorizedRelation> observedCompile = new AtomicReference<>();
    private final AtomicReference<ConnectorQueryAuthority> observedLifetime = new AtomicReference<>();

    @BeforeEach
    void setUp() throws Exception {
        meta = MetaFileFixture.metadata(warehouse, false);
        endpoint = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        endpoint.start();
        meta.startControlPlane(endpoint.getAddress().getPort());
        features = new MetaFeatureCatalog(meta::runtime, new MetaTrainingDatasets(meta::runtime));
        var store = new TestCatalogDeployments();
        initializeSourceCatalog(store);
        var roles = new InMemoryRoleStore();
        roles.createRole(Role.of("feature-role"));
        roles.grantRoleToUser(UserRoleAssignment.of(USER.principal(), "feature-role"));
        var grants = new MutableGrantStore();
        grants.addGrant(PrivilegeGrant.of("feature-role", Privilege.ALL, "SCHEMA", "lake", "ml", null, null));
        grants.addGrant(PrivilegeGrant.of("feature-role", Privilege.SELECT, "TABLE", "lake", "raw", "customers", null));
        var records = new org.pangrova.metadata.testinfra.CatalogPolicyRecords();
        var policies = new org.pangrova.metadata.security.TableControlRowPolicyStore(
                metadata.catalogRegistry().tableGovernance(), records);
        var masks = new org.pangrova.metadata.security.TableControlColumnMaskStore(
                metadata.catalogRegistry().tableGovernance(), records);
        policies.savePolicy(new RowPolicy(0, "source_rows", "lake", "raw", "customers",
                "customer_id >= 100", List.of("feature-role"), true, 1, null));
        masks.saveColumnMask(new ColumnMask(0, "source_secret", "lake", "raw", "customers", "secret",
                "'hidden'", List.of("feature-role"), List.of(), true, null));
        var access = new DynamicRbacAccessControl(grants, roles,
                new RowLevelSecurityFilter(policies), new ColumnMaskingProcessor(masks));
        compiler = new SqlCompiler().withSessionPlanner((scope, revision) -> new PangrovaPlanner(
                new MetadataSchemaBuilder(
                        TestMetadataBootstrap.metadataService(metadata), metadata.catalogRegistry())
                        .buildRootSchema(scope), List.of(scope.getCatalog().orElseThrow(), scope.getSchema().orElseThrow())));
        transport = new RemoteTaskDispatcher(org.pangrova.common.resilience.CircuitBreakerPolicy.noOp(),
                org.pangrova.testing.testkit.constants.TestObservability.TRACING);
        taskTracker = new CoordinatorTaskTracker();
        var dispatcherContext = QueryDispatcherContext.withDefaults(compiler,
                new AccessControlEnforcer(access), new ColumnMaskApplier(access), new RowFilterApplier(access),
                transport, new TaskScheduler(new LoadBalancedStrategy(), ignoredTenantForPlacement -> java.util.Optional.empty()),
                new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry()),
                taskTracker, metadata.catalogRegistry(), null, null, 0);
        var exports = new DurableFeatureExportService(features,
                new SnapshotGenerationSplitPlanner(metadata.catalogRegistry()), warehouse.resolve("exports").toString(),
                metadata.catalogRegistry());
        var service = new FeatureViewStatementService(features, exports, access, (sql, actor, selected, metadataOnlyDeployments) -> {
            observedLifetime.set(actor.queryAuthority().orElseThrow());
            AuthorizedRelation compiled = queryDispatcher.compileAuthorizedRelation(sql, actor, selected, metadataOnlyDeployments);
            observedCompile.set(compiled);
            return compiled;
        });
        var tasks = new HashMap<Class<? extends Statement>, org.pangrova.coordinator.query.execution.dispatch.MetadataTask<?>>();
        var factory = new MetadataExecutionFactory(tasks);
        FeatureViewMetadataTasks.register(factory, service);
        var statements = new StatementDispatcher(new StatementDispatcherContext(null, List.of(factory),
                List.of(event -> completed.set(event.result())), access));
        queryDispatcher = new QueryDispatcher(dispatcherContext, statements);
        queryManager = new QueryManager(QueryManagerTestContexts.minimal(
                queryDispatcher, org.pangrova.testing.testkit.constants.TestObservability.TRACING));
    }

    private void initializeSourceCatalog(TestCatalogDeployments store) {
        store.saveCatalogDescriptor(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "paimon",
                CatalogState.ACTIVE, Map.of("warehouse", warehouse.toUri().toString()), "", Set.of()));
        connectorFactory = new PluginConnectorHandleFactory(ConnectorFactory.class.getClassLoader(),
                new SecretResolverRegistry(), ignored -> Optional.empty());
        metadata = TestMetadataBootstrap.connector(memoryTableStores(), store, connectorFactory);
        var sourceSession = SessionContextConverter.toConnectorSession(session(), "lake", "raw");
        var connectorMetadata = metadata.catalogRegistry().getCatalog("lake").getMetadata(sourceSession);
        connectorMetadata.createSchema(sourceSession, "raw", Map.of());
        connectorMetadata.createTable(sourceSession, new ConnectorTableMetadata(
                new SchemaTableName("raw", "customers"), List.of("customer_id", "event_ts", "secret"),
                List.of(new ConnectorTableMetadata.Column("customer_id", PangrovaType.BIGINT),
                        new ConnectorTableMetadata.Column("event_ts", PangrovaType.TIMESTAMP),
                        new ConnectorTableMetadata.Column("secret", PangrovaType.VARCHAR)), Map.of()));
        var registry = metadata.catalogRegistry();
        var source = connectorMetadata.getTableHandle(sourceSession, new SchemaTableName("raw", "customers"));
        registry.tableControl().registrations().adopt("lake", "raw", "customers", USER.principal(),
                connectorMetadata.getTableIdentity(sourceSession, source),
                connectorMetadata.observeVersion(sourceSession, source));
    }

    @AfterEach
    void close() throws Exception {
        Throwable failure = null;
        for (var owner : new AutoCloseable[]{
                queryManager == null ? null : () -> assertThat(queryManager.awaitAllQueries(5000)).isTrue(),
                transport,
                metadata == null ? null : metadata::shutdown,
                connectorFactory == null ? null : connectorFactory::shutdown,
                meta,
                endpoint == null ? null : () -> endpoint.stop(0)}) {
            if (owner == null) continue;
            try {
                owner.close();
            } catch (Exception | Error cleanup) {
                if (failure == null) {
                    failure = cleanup;
                } else if (failure != cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
        }
        if (failure instanceof Error error) throw error;
        if (failure instanceof Exception exception) throw exception;
    }

    @Test
    void createCompilesRealSourceSqlWithRlsAndMaskRatherThanTrustingAnExecutionPlan() {
        dispatch("CREATE FEATURE VIEW customer_features VERSION 1 AS '" + definition("customers") + "'");
        var stored = features.findFeatureView(id("customer_features"), 1).orElseThrow();
        assertThat(stored.sourceQuery()).isEqualTo("SELECT customer_id,event_ts,secret FROM customers");
        assertThat(stored.definitionJson()).doesNotContain("source_plan");
        assertThat(stored.sourcePlan()).isEqualTo(observedCompile.get().planBytes());
        var observed = observedCompile.get().observedPolicies().get("lake.raw.customers");
        assertThat(observed.rowFilter()).hasValueSatisfying(filter -> assertThat(filter).contains("100"));
        assertThat(observed.columnMasks().get("secret")).hasValue("'hidden'");
        assertThat(observedCompile.get().sources().get(0).qualifiedName()).isEqualTo("lake.raw.customers");
    }


    @Test
    void publishUsesMonotonicEpochFenceAndRejectsAba() {
        dispatch("CREATE FEATURE VIEW customer_features VERSION 1 AS '" + definition("customers") + "'");
        dispatch("CREATE FEATURE VIEW customer_features VERSION 2 AS '" + definition("customers").replace("v1", "v2") + "'");
        dispatch("ALTER FEATURE VIEW customer_features PUBLISH VERSION 1");
        dispatch("ALTER FEATURE VIEW customer_features PUBLISH VERSION 2 EXPECTING EPOCH 1");
        dispatch("ALTER FEATURE VIEW customer_features PUBLISH VERSION 1 EXPECTING EPOCH 2");
        assertThat(completed.get().rows().get(0).getLong("publication_epoch")).isEqualTo(3);
        assertThatThrownBy(() -> dispatch("ALTER FEATURE VIEW customer_features PUBLISH VERSION 2 EXPECTING EPOCH 1"))
                .hasMessageContaining("publication epoch changed");
    }

    @Test
    void rejectsClientPlansMismatchedOutputEntityEventAndTypes() {
        String base = definition("customers");
        assertThatThrownBy(() -> dispatch("CREATE FEATURE VIEW forged VERSION 1 AS '"
                + base.replace("\"source_query\":", "\"source_plan_base64\":\"AQID\",\"source_query\":") + "'"))
                .hasMessageContaining("source_plan_base64");
        assertThatThrownBy(() -> dispatch("CREATE FEATURE VIEW bad_entity VERSION 1 AS '"
                + base.replace("\"entity_keys\":[\"customer_id\"]", "\"entity_keys\":[\"missing\"]") + "'"))
                .hasMessageContaining("entity_keys");
        assertThatThrownBy(() -> dispatch("CREATE FEATURE VIEW bad_event VERSION 1 AS '"
                + base.replace("\"event_time\":\"event_ts\"", "\"event_time\":\"secret\"") + "'"))
                .hasMessageContaining("event_time");
        assertThatThrownBy(() -> dispatch("CREATE FEATURE VIEW bad_type VERSION 1 AS '"
                + base.replace("\"customer_id\":\"BIGINT\"", "\"customer_id\":\"VARCHAR\"") + "'"))
                .hasMessageContaining("compiled output type");
    }
    private void dispatch(String sql) {
        String queryId = "feature-statement-" + ++statementNumber;
        try {
            queryManager.submitQuery(queryId, sql, session());
            assertThat(queryManager.getQueryState(queryId)).contains(QueryState.FINISHED);
        } finally {
            assertThat(queryManager.getActiveQueryCount()).isZero();
            assertThat(queryManager.getActiveQueryIds()).isEmpty();
            var lifetime = observedLifetime.get();
            if (lifetime != null && queryId.equals(lifetime.queryId())) {
                assertThat(lifetime.isClosed()).isTrue();
                lifetime.requireDrained();
            }
        }
    }
    private static FeatureViewId id(String name) { return new FeatureViewId(TENANT, "lake", "ml", name); }
    private static QuerySession session() {
        return new QuerySession("feature-query", Map.of("catalog", "lake", "schema", "ml"), USER, TENANT, java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }
    private static String definition(String sourceQueryTable) {
        return "{\"entity_keys\":[\"customer_id\"],\"event_time\":\"event_ts\","
                + "\"source_table\":\"lake.raw.customers\","
                + "\"source_query\":\"SELECT customer_id,event_ts,secret FROM " + sourceQueryTable + "\","
                + "\"transform_version\":\"v1\",\"schema\":{\"customer_id\":\"BIGINT\",\"event_ts\":\"TIMESTAMP\",\"secret\":\"VARCHAR\"},"
                + "\"freshness_target_ms\":60000,\"lineage\":[\"lake.raw.customers\"]}";
    }
}
