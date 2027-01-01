package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.planner.metadata.catalog.MetadataSchemaBuilder;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.coordinator.metadata.TestMetadataBootstrap;
import org.pangrova.server.coordinator.bootstrap.catalog.CatalogInstallationFixtures;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Verified catalog deployment, per-session schemas and real backing-store I/O errors. */
class SqlCompilerSessionIntegrationTest {
    @TempDir Path warehouse;

    @Test
    void startupServicesNeedNoQueryIdentityAndSchemasRemainTenantScopedAndDynamic() throws Exception {
        Files.createDirectory(warehouse.resolve("alpha"));
        Files.createDirectory(warehouse.resolve("beta"));
        var projection = new MetaCatalogDeploymentProjection();
        var descriptor = new CatalogDescriptor("scoped_lance", CatalogType.CONNECTOR,
                "lance", CatalogState.ACTIVE, Map.of("warehouse", warehouse.toString()), "", Set.of());
        assertThat(CatalogInstallationFixtures.prepare(projection, List.of(descriptor), 8).publish()).isTrue();
        var connector = new CoordinatorMetaRuntimeTlsTest.MetadataInventoryConnector() {
            @Override public Directory getMetadata(ConnectorSession session) {
                return new Directory(warehouse.resolve(session.getProperties().get("tenant_id")));
            }
        };
        var metadata = TestMetadataBootstrap.connector(memoryTableStores(), projection,
                d -> new org.pangrova.metadata.connector.ConnectorCatalogHandle(d, connector));
        try {
            var template = new SqlCompilerFactory(metadata).buildSqlCompiler(
                    new CoordinatorMetaCatalogAuthority(() -> null), projection,
                    (session, table, snapshot, catalog, access) -> {
                        throw new AssertionError("Constant planning must not read a physical table");
                    });
            assertThatThrownBy(() -> template.compileToResult("SELECT 1"))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("forSession");
            assertDispatcherStartup(metadata, template);
            assertDynamicTenantSchemas(metadata, template);
            assertBackendErrorsPropagate(metadata);
        } finally {
            metadata.shutdown();
        }
    }

    private static void assertDispatcherStartup(
            MetadataBootstrap metadata, SqlCompiler template) {
        var workers = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
        var scheduler = QueryPlacementFactory.createShared("load-balanced");
        try (var dispatcher = new RemoteTaskDispatcher(
                org.pangrova.common.resilience.CircuitBreakerPolicy.noOp(),
                org.pangrova.testing.testkit.constants.TestObservability.TRACING)) {
            var deps = QueryDispatcherContext.withDefaults(template, null, null, null, dispatcher,
                    scheduler, workers,
                    new CoordinatorTaskTracker(), metadata.catalogRegistry(), null, null, 0L);
            assertThatCode(() -> new QueryDispatcher(deps, null, null)).doesNotThrowAnyException();
        }
    }

    private static void assertDynamicTenantSchemas(MetadataBootstrap metadata, SqlCompiler template) {
        ConnectorSession alpha = session("alpha", "alice");
        ConnectorSession beta = session("beta", "bob");
        var handle = metadata.catalogRegistry().getCatalog("scoped_lance");
        var alphaRoot = new MetadataSchemaBuilder(
                TestMetadataBootstrap.metadataService(metadata), metadata.catalogRegistry())
                .buildRootSchema(alpha);
        var betaRoot = new MetadataSchemaBuilder(
                TestMetadataBootstrap.metadataService(metadata), metadata.catalogRegistry())
                .buildRootSchema(beta);
        var alphaCatalog = alphaRoot.getSubSchema("scoped_lance", false);
        var betaCatalog = betaRoot.getSubSchema("scoped_lance", false);
        assertThat(alphaCatalog.getSubSchemaMap()).isEmpty();
        handle.getMetadata(alpha).createSchema(alpha, "alpha_only", java.util.Map.of());
        assertThat(alphaCatalog.getSubSchemaMap()).containsOnlyKeys("alpha_only");
        assertThat(betaCatalog.getSubSchemaMap()).isEmpty();
        handle.getMetadata(beta).createSchema(beta, "beta_only", java.util.Map.of());
        assertThat(betaCatalog.getSubSchemaMap()).containsOnlyKeys("beta_only");
        assertThat(alphaCatalog.getSubSchemaMap()).containsOnlyKeys("alpha_only");
        var alphaCompiler = template.forSession(alpha);
        var betaCompiler = template.forSession(beta);
        assertThat(alphaCompiler.planner()).isNotSameAs(betaCompiler.planner());
        assertThat(alphaCompiler.forSession(alpha)).isSameAs(alphaCompiler);
        assertThatThrownBy(() -> template.forSession(alpha, java.util.OptionalLong.of(0L)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("admitted query authority");
        assertThatThrownBy(() -> alphaCompiler.forSession(beta))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("another session");
        assertThat(alphaCompiler.compileToPlannedQuery("SELECT 1")).isNotNull();
        var missing = SessionContextConverter.toConnectorSession(new QuerySession(
                "missing-tenant", Map.of("tenant_id", "forged", "pangrova.tenant_id", "forged"),
                new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH), null, java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()));
        assertThatThrownBy(() -> template.forSession(missing))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("tenant_id");
    }

    private static ConnectorSession session(String tenant, String user) {
        return SessionContextConverter.toConnectorSession(new QuerySession(
                "scope-" + tenant, Map.of("catalog", "scoped_lance"),
                new UserIdentity(user, Set.of(), Map.of(), Instant.EPOCH), tenant, java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()));
    }

    private void assertBackendErrorsPropagate(MetadataBootstrap metadata) throws IOException {
        var session = session("alpha", "alice");
        var root = new MetadataSchemaBuilder(TestMetadataBootstrap.metadataService(metadata), metadata.catalogRegistry())
                .buildRootSchema(session);
        var catalog = root.getSubSchema("scoped_lance", false);
        Files.move(warehouse.resolve("alpha"), warehouse.resolve("offline"));
        assertThatThrownBy(catalog::getSubSchemaMap).hasRootCauseInstanceOf(java.nio.file.NoSuchFileException.class);
        var bindings = new org.pangrova.planner.metadata.catalog.PlanningReadBindingResolver(
                metadata.catalogRegistry(), session);
        var collector = new org.pangrova.planner.statistics.StatisticsCollector(bindings::statistics);
        assertThatThrownBy(() -> collector.getStatistics(new QualifiedTableName("scoped_lance", "alpha_only", "items")))
                .hasRootCauseInstanceOf(java.nio.file.NoSuchFileException.class);
    }

    private static final class Directory extends CoordinatorMetaRuntimeTlsTest.InventoryMetadata {
        private final Path directory;

        Directory(Path directory) {
            this.directory = directory;
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session) {
            try (var children = Files.list(directory)) {
                return children.map(child -> child.getFileName().toString()).sorted().toList();
            } catch (IOException unavailable) {
                throw new UncheckedIOException(unavailable);
            }
        }

        @Override
        public void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties) {
            try {
                Files.createDirectory(directory.resolve(schemaName));
            } catch (IOException unavailable) {
                throw new UncheckedIOException(unavailable);
            }
        }

        @Override
        public org.pangrova.connector.api.metadata.table.ConnectorTableHandle getTableHandle(
                ConnectorSession session, org.pangrova.connector.api.metadata.table.SchemaTableName name) {
            listSchemaNames(session);
            return super.getTableHandle(session, name);
        }
    }
}
