package org.pangrova.coordinator.generation;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.coordinator.ai.embedding.DurableGeneratedValueBuildService;
import org.pangrova.coordinator.ai.embedding.GeneratedValueMaterializationCoordinator;
import org.pangrova.coordinator.ai.embedding.SynchronousGeneratedWritePolicy;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.query.statement.DdlExecutor;
import org.pangrova.coordinator.query.statement.dml.GeneratedColumnWriteGuard;
import org.pangrova.coordinator.testinfra.ModelAuthorityFixtures;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.AutoEmbeddingColumnSpec;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.api.enums.EmbeddingMode;
import org.pangrova.parser.build.type.RawSqlTypeParser;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.security.postgresql.tenant.PostgresDeferredTenantAuthority;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.planner.type.ConnectorColumnTypeMapper;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.write.WriteAuthorityRequest;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.postgresql.ds.PGSimpleDataSource;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Local release-policy fixture, actual SDK/PG DDL and protected compiler receipt, never real Native qualification. */
class SynchronousGeneratedReleaseIntegrationTest extends org.pangrova.testing.testkit.ContainerTestBase {
    private static final String TENANT = "tenant-a";
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "sales", "documents");

    @Test
    void qualifiedReleaseUsesOriginalSdkDdlAndCompiledWriteOwner(@TempDir Path warehouse) throws Exception {
        verify((PGSimpleDataSource) SharedPostgresContainer.migratedDataSource("generated_sync_release"), warehouse);
    }

    static void verify(PGSimpleDataSource db, Path warehouse) throws Exception {
        var configuration = new Configuration();
        configuration.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        var properties = Map.of("type", "jdbc", "uri", db.getURL(), "warehouse", warehouse.toString(),
                "jdbc.user", db.getUser(), "jdbc.password", db.getPassword(), "jdbc.schema-version", "V1");
        try (var catalog = (JdbcCatalog) CatalogUtil.buildIcebergCatalog("sync-qualified", properties, configuration)) {
            catalog.createNamespace(Namespace.of("sales"));
            var connector = new IcebergConnector("lake", catalog);
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            try {
                registry.register(new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                        Map.of("warehouse", warehouse.toString()), "", Set.of(TENANT), "sync-release-catalog", 1L));
                verifyOwner(db, warehouse, catalog, registry);
            } finally {
                registry.shutdown();
            }
        }
    }

    private static void verifyOwner(PGSimpleDataSource db, Path warehouse, JdbcCatalog catalog,
            CatalogRegistry registry) {
        GeneratedAuthorityTestFixtures.provisionModel(db);
        var worker = GeneratedBuildTestWorkers.worker(true);
        var workerSelector = new GeneratedBuildTestWorkers.InventoryWorkerSelector(worker);
        String inventory = Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray());
        // Independent fixtures exercise the release-owned policy; these strings are not actual release evidence.
        var policy = SynchronousGeneratedWritePolicy.forQualifiedRelease("a".repeat(64), "a".repeat(64),
                "b".repeat(64), inventory, Set.of(ConnectorFormat.ICEBERG));
        var artifacts = ModelAuthorityFixtures.artifacts();
        var service = new DurableGeneratedValueBuildService(artifacts.builds(db), artifacts.generatedSubmissions(db),
                new SnapshotGenerationSplitPlanner(registry), workerSelector, warehouse.toString(), registry,
                new OtelExecutionTraceContextFactory());
        var coordinator = new GeneratedValueMaterializationCoordinator(registry, service, db,
                new JdbcWriteCommitJournal(db), ModelAuthorityFixtures.models(), new PostgresDeferredTenantAuthority(),
                AuthorizationTransactionGate::lockPublication, TableWriteAuthorityFixture.create(), policy);
        coordinator.bindCommitSubscription("lake"::equals);
        var actor = new QuerySession("fixture-create", Map.of("catalog", "lake", "schema", "sales"),
                new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var ddl = new DdlExecutor(registry, null, null, coordinator);
        ddl.executeCreateTable(new CreateTableStatement(Identifier.of("lake", "sales", "documents"), List.of(
                new CreateTableStatement.ColumnDefinition("title", RawSqlTypeParser.parse("VARCHAR"), true,
                        Optional.empty(), Optional.empty()),
                new CreateTableStatement.ColumnDefinition("body", RawSqlTypeParser.parse("VARCHAR"), true,
                        Optional.empty(), Optional.empty()),
                new CreateTableStatement.ColumnDefinition("embedding", RawSqlTypeParser.parse("VECTOR(768)"), true,
                        Optional.empty(), Optional.of(new AutoEmbeddingColumnSpec("catalog.embed",
                                List.of("title", "body"), EmbeddingMode.SYNC)))),
                false, List.of(), List.of(), List.of(), false, Optional.empty(), Map.of()), actor);
        assertThat(catalog.loadTable(TableIdentifier.of("sales", "documents")).schema().columns()).hasSize(3);
        var writer = new QuerySession("fixture-write", actor.sessionProperties(), actor.userIdentity(), TENANT,
                Optional.empty(), actor.traceContext(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var connectorSession = SessionContextConverter.toConnectorSession(writer, "lake", "sales");
        var metadata = registry.getCatalog("lake").getMetadata(connectorSession);
        var handle = metadata.getTableHandle(connectorSession, new SchemaTableName("sales", "documents"));
        var actual = metadata.getTableMetadata(connectorSession, handle);
        var definitions = GeneratedColumnMetadataCodec.decode(actual.properties());
        assertThat(definitions.getDefinitions(0).getExecutionMode()).isEqualTo(ExecutionMode.EXECUTION_MODE_SYNC);
        assertThat(metadata.synchronousGeneratedWriteFormat(connectorSession, Optional.of(handle)))
                .contains(ConnectorFormat.ICEBERG);
        GeneratedColumnWriteGuard.requireNativeMaterializationPlan(actual, connectorSession, TABLE,
                "InsertStatement", coordinator, actor.userIdentity(), true);

        var scope = GeneratedAuthorityTestFixtures.scope(db, TABLE, actual, definitions);
        org.pangrova.metadata.testinfra.GenerationAuthorityFixtures.provision(db, TENANT, "alice", scope);
        coordinator.bindSourceCompiler((sql, who) -> GeneratedProtectedInputFixtures.compiled(
                List.of("body", "title"), actual.typedColumns(), actual.columns()));
        var compiler = compiler(actual);
        var plan = compiler.compileToPlannedQuery("INSERT INTO documents (title, body) VALUES ('one', 'text')");
        var proof = plan.observeWriteInput(compiler).synchronousInsert().orElseThrow();
        var request = new WriteAuthorityRequest(TABLE, connectorSession, "INSERT", List.of(),
                Set.of(Privilege.INSERT), proof.declaration(), false, Optional.of(proof.forExecution(writer.queryId())));
        var receipt = coordinator.writeAuthority(request);
        var synchronous = DeferredAuthorizationScopeCodec.synchronousWrite(receipt).orElseThrow();
        assertThat(synchronous.plan()).isEqualTo(proof.forExecution(writer.queryId()));
        assertThat(synchronous.qualification().nativeInventorySha256()).isEqualTo(inventory);
        assertThat(synchronous.qualification().format()).isEqualTo(ConnectorFormat.ICEBERG);
        assertThat(synchronous.completion()).isEmpty();
        assertThat(DeferredAuthorizationScopeCodec.decode(receipt.authorizationScope()).definitionSnapshot()
                .orElseThrow().models()).singleElement().satisfies(model ->
                        assertThat(model.deploymentVersion()).isEqualTo("model-v7"));
    }

    private static SqlCompiler compiler(ConnectorTableMetadata actual) {
        var root = CalciteSchema.createRootSchema(false);
        var schema = root.add("lake", new AbstractSchema()).add("sales", new AbstractSchema());
        schema.add("documents", new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                return ConnectorColumnTypeMapper.rowType(actual.typedColumns(), factory);
            }
            @Override public <T> T unwrap(Class<T> type) {
                return type.isInstance(actual) ? type.cast(actual) : super.unwrap(type);
            }
        });
        return new SqlCompiler(new PangrovaPlanner(root, List.of("lake", "sales")), new SubstraitConverter(),
                new SubstraitPlanSerializer());
    }
}
