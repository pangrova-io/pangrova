package org.pangrova.coordinator.metadata;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.lance.LanceHistoricalReadFixture;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.paimon.PaimonMetadata;
import org.pangrova.connector.paimon.PaimonSplitRegistry;
import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcher;
import org.pangrova.coordinator.query.execution.dispatch.StatementDispatcherContext;
import org.pangrova.coordinator.query.execution.dispatch.task.DescribeTableTask;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.coordinator.result.CoordinatorResultBuffer;
import org.pangrova.coordinator.result.CoordinatorResultService;
import org.pangrova.coordinator.result.CoordinatorResultWriter;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.CatalogHealthStatus;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.statement.DescribeTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.table.postgresql.provider.PostgresTableStoreFactory;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.policy.PrivilegeGrant;
import org.pangrova.security.api.policy.Role;
import org.pangrova.security.api.policy.UserRoleAssignment;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.security.mask.InMemoryEnrichedColumnMaskStore;
import org.pangrova.testing.testkit.security.policy.InMemoryRoleStore;
import org.pangrova.testing.testkit.security.policy.StaticGrantStore;
import org.pangrova.testing.testkit.security.rowfilter.EmptyRowPolicyStore;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.result.CoordinatorResultTestAccess.streamedRoot;

/** Actual SQL dispatcher, PostgreSQL owner/deployment authority, three official SDKs and the Arrow result writer. */
@Tag("integration")
class DescribeExtendedSdkIntegrationTest {
    private static final String FILE = FileColumnDeclaration.COLUMN_PREFIX;
    private static final String STORAGE = FileColumnDeclaration.STORAGE_PREFIX;
    private static final String TENANT = "tenant-a";
    private static final UserIdentity READER = new UserIdentity("reader", Set.of(), Map.of(), Instant.EPOCH);
    private static final SchemaTableName CORPUS = new SchemaTableName("db", "corpus");
    private static final List<String> LEGACY = List.of("column_name", "data_type");
    private static final List<String> EXTENDED = List.of("column_name", "data_type", "file_storage", "write_default");

    /**
     * DESCRIBE publishes a FILE column as the row shape the engine declares for that domain, which is the same
     * declaration a result schema gives the column; derived from the authority rather than restated here.
     */
    private static final String FILE_ROW =
            org.pangrova.types.mapping.PangrovaTypeConverter.fromSqlTypeName("FILE").getDisplayName();
    @TempDir Path warehouse;

    @Test
    void describePreservesLegacyContractAndExtendsOnlyExactAuthorizedFileDeclarations() throws Exception {
        verify(MigratedPostgres.create(), warehouse);
    }

    private static void verify(DataSource db, Path warehouse) throws Exception {
        Path ice = Files.createDirectory(warehouse.resolve("iceberg"));
        Path pai = Files.createDirectory(warehouse.resolve("paimon"));
        var directory = new PostgresCatalogDeploymentRepository(db);
        directory.saveCatalogDescriptor(descriptor("ice", "iceberg", ice, Map.of("type", "hadoop")));
        directory.saveCatalogDescriptor(descriptor("pai", "paimon", pai, Map.of("cache-enabled", "false")));
        try (var lance = LanceHistoricalReadFixture.openFile(db, warehouse.resolve("lance"),
                    name -> CatalogExecutionBindingFactory.from(
                            directory.getCatalogDescriptor(name).orElseThrow()).toByteArray());
                var iceSdk = new HadoopCatalog(new Configuration(), ice.toString());
                var paiSdk = new FileSystemCatalog(new LocalFileIO(), new org.apache.paimon.fs.Path(pai.toString()));
                var splitRegistry = new PaimonSplitRegistry();
                var results = new Results()) {
            var iceberg = new IcebergMetadata(iceSdk, "ice");
            var paimon = new PaimonMetadata(paiSdk, "pai", splitRegistry);
            var registry = new CatalogRegistry(new PostgresTableStoreFactory().create(Optional.of(db)), directory,
                    descriptor -> new MetadataFixtureHandle(descriptor, switch (descriptor.provider()) {
                            case "iceberg" -> ignored -> iceberg;
                            case "paimon" -> ignored -> paimon;
                            case "lance" -> lance.connector()::getMetadata;
                            default -> throw new IllegalArgumentException("Unexpected fixture connector");
                        }), null, null);
            try {
                registry.initialize();
                var task = new DescribeTableTask(new ShowDescribeExecutor(registry));
                var access = authority(List.of(grant("ice", "corpus"), grant("pai", "corpus"),
                        grant("ice", "plain"), grant("pai", "plain"), grant(lance.catalog(), lance.table().table())));
                prepare(registry, "ice");
                prepare(registry, "pai");
                verifyIceberg(ice, registry, task, access, results);
                verifyPaimon(pai, registry, task, access, results);
                results.assertRows(task, access, "DESCRIBE TABLE " + lance.catalog() + ".db.records", LEGACY,
                        List.of(List.of("id", "INTEGER"), List.of("attachment", FILE_ROW),
                                List.of("ordinary", FILE_ROW)));
                adopt(registry, lance.catalog(), lance.table());
                results.assertRows(task, access, "DESCRIBE TABLE " + lance.catalog() + ".db.records EXTENDED", EXTENDED,
                        List.of(row("id", "INTEGER", null), row("attachment", FILE_ROW, "MANAGED"),
                                row("ordinary", FILE_ROW, null)));
                assertThatThrownBy(() -> results.read(task, authority(List.of()), "DESCRIBE ice.db.corpus EXTENDED",
                        EXTENDED)).isInstanceOf(AccessDeniedException.class);
                assertThatThrownBy(() -> results.read(task, null, "DESCRIBE ice.db.corpus EXTENDED",
                        EXTENDED)).isInstanceOf(AccessDeniedException.class);
            } finally {
                registry.shutdown();
            }
        }
    }

    private static CatalogDescriptor descriptor(String catalog, String provider, Path warehouse,
            Map<String, String> options) {
        var properties = new LinkedHashMap<>(options);
        properties.put("warehouse", warehouse.toString());
        return new CatalogDescriptor(catalog, CatalogType.CONNECTOR, provider, CatalogState.ACTIVE,
                properties, "", Set.of(TENANT));
    }

    private static void prepare(CatalogRegistry registry, String catalog) {
        var session = SessionContextConverter.toConnectorSession(query(), catalog, "db");
        var metadata = registry.metadataForQuery(catalog, session);
        metadata.createSchema(session, "db", Map.of());
        var columns = List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
                file("managed"), file("external"), file("ordinary"));
        var properties = new LinkedHashMap<>(Map.of(FILE + "managed", "true", STORAGE + "managed", "MANAGED",
                FILE + "external", "true"));
        if ("pai".equals(catalog)) {
            properties.put("bucket", "-1");
            properties.put("file.format", "parquet");
        }
        metadata.createTable(session, new ConnectorTableMetadata(CORPUS,
                columns.stream().map(ConnectorTableMetadata.Column::name).toList(), columns, properties));
        metadata.createTable(session, new ConnectorTableMetadata(new SchemaTableName("db", "plain"),
                List.of("id"), List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)), Map.of()));
    }

    private static void verifyIceberg(Path warehouse, CatalogRegistry registry, DescribeTableTask task,
            AccessControl access, Results results) throws Exception {
        try (var sdk = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            var table = sdk.loadTable(TableIdentifier.of("db", "corpus"));
            var writer = Parquet.writeData(table.io().newOutputFile(table.location() + "/data/fixture.parquet"))
                    .schema(table.schema()).withSpec(table.spec()).createWriterFunc(GenericParquetWriter::create).build();
            try (writer) {
                var record = GenericRecord.create(table.schema());
                record.setField("id", 1L);
                writer.write(record);
            }
            table.newAppend().appendFile(writer.toDataFile()).commit();
            Path data = warehouse.resolve("db/corpus/data/fixture.parquet");
            Path held = warehouse.resolve("held-iceberg-data");
            Files.move(data, held);
            try {
                verifyRows(task, access, results, "ice");
                adopt(registry, "ice", CORPUS);
                verifyRows(task, access, results, "ice");
                table.updateProperties().set(STORAGE + "managed", "EXTERNAL").commit();
                results.assertRows(task, access, "DESCRIBE ice.db.corpus EXTENDED", EXTENDED,
                        changedRows());
            } finally {
                Files.move(held, data);
            }
        }
    }

    private static void verifyPaimon(Path warehouse, CatalogRegistry registry, DescribeTableTask task,
            AccessControl access, Results results) throws Exception {
        try (var sdk = new FileSystemCatalog(new LocalFileIO(), new org.apache.paimon.fs.Path(warehouse.toString()))) {
            var id = Identifier.create("db", "corpus");
            var table = (FileStoreTable) sdk.getTable(id);
            var build = table.newBatchWriteBuilder();
            try (var writer = build.newWrite(); var commit = build.newCommit()) {
                writer.write(GenericRow.of(1L, null, null, null));
                commit.commit(writer.prepareCommit());
            }
            Path data;
            try (var files = Files.walk(warehouse.resolve("db.db/corpus"))) {
                data = files.filter(path -> path.toString().endsWith(".parquet")).findFirst().orElseThrow();
            }
            Path held = warehouse.resolve("held-paimon-data");
            Files.move(data, held);
            try {
                verifyRows(task, access, results, "pai");
                adopt(registry, "pai", CORPUS);
                verifyRows(task, access, results, "pai");
                var metadataReader = authority(List.of(PrivilegeGrant.of(
                        "reader-role", Privilege.SELECT, "TABLE", "pai", "db", "corpus", null)));
                var system = results.read(task, metadataReader, "DESCRIBE pai.db.corpus$snapshots EXTENDED", EXTENDED);
                assertThat(system).isNotEmpty().allSatisfy(row -> {
                    assertThat(row.get(2)).isNull();
                    assertThat(row.get(3)).isNull();
                });
                assertThat(system).extracting(row -> row.get(0)).contains("snapshot_id")
                        .doesNotContain("managed");
                sdk.alterTable(id, List.of(SchemaChange.setOption(STORAGE + "managed", "EXTERNAL")), false);
                results.assertRows(task, access, "DESCRIBE pai.db.corpus EXTENDED", EXTENDED,
                        changedRows());
            } finally {
                Files.move(held, data);
            }
            // A replacement is an ordinary catalog lifecycle operation, not the captured table owner.
            sdk.dropTable(id, false);
            sdk.createTable(id, org.apache.paimon.schema.Schema.newBuilder()
                    .column("replacement", org.apache.paimon.types.DataTypes.BIGINT()).build(), false);
            assertThatThrownBy(() -> results.read(task, access, "DESCRIBE pai.db.corpus EXTENDED", EXTENDED))
                    .isInstanceOf(AccessDeniedException.class);
            assertThatThrownBy(() -> results.read(task, access, "DESCRIBE pai.db.corpus", LEGACY))
                    .isInstanceOf(AccessDeniedException.class);
        }
    }

    private static List<List<String>> changedRows() {
        return List.of(row("id", "BIGINT", null), row("managed", FILE_ROW, "EXTERNAL"),
                row("external", FILE_ROW, "EXTERNAL"), row("ordinary", FILE_ROW, null));
    }

    private static void verifyRows(DescribeTableTask task, AccessControl access, Results results, String catalog)
            throws Exception {
        String sql = "DESCRIBE " + catalog + ".db.corpus";
        results.assertRows(task, access, sql, LEGACY, List.of(List.of("id", "BIGINT"),
                List.of("managed", FILE_ROW), List.of("external", FILE_ROW), List.of("ordinary", FILE_ROW)));
        results.assertRows(task, access, sql + " EXTENDED", EXTENDED, List.of(row("id", "BIGINT", null),
                row("managed", FILE_ROW, "MANAGED"), row("external", FILE_ROW, "EXTERNAL"),
                row("ordinary", FILE_ROW, null)));
        results.assertRows(task, access, "DESCRIBE " + catalog + ".db.plain EXTENDED", EXTENDED,
                List.of(row("id", "BIGINT", null)));
    }

    private static List<String> row(String name, String type, String storage) {
        return Arrays.asList(name, type, storage, null);
    }

    private static ConnectorTableMetadata.Column file(String name) {
        return new ConnectorTableMetadata.Column(name, PangrovaType.STRUCT, OptionalInt.empty(),
                PangrovaTypeConverter.fromSqlTypeName("FILE"));
    }

    private static void adopt(CatalogRegistry registry, String catalog, SchemaTableName name) {
        var session = SessionContextConverter.toConnectorSession(query(), catalog, name.schema());
        var metadata = registry.metadataForQuery(catalog, session);
        var handle = metadata.getPhysicalTableHandle(session, name);
        registry.tableControl().registrations().adopt(catalog, name.schema(), name.table(), READER.principal(),
                metadata.getTableIdentity(session, handle), metadata.observeVersion(session, handle));
    }

    private static QuerySession query() {
        return new QuerySession(UUID.randomUUID().toString(), Map.of("catalog", "ice", "schema", "db"), READER,
                TENANT, Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static PrivilegeGrant grant(String catalog, String table) {
        return PrivilegeGrant.of("reader-role", Privilege.SHOW_COLUMNS, "TABLE", catalog, "db", table, null);
    }

    private static AccessControl authority(List<PrivilegeGrant> grants) {
        var roles = new InMemoryRoleStore();
        roles.createRole(Role.of("reader-role"));
        roles.grantRoleToUser(UserRoleAssignment.of(READER.principal(), "reader-role"));
        return new DynamicRbacAccessControl(new StaticGrantStore(grants), roles,
                new RowLevelSecurityFilter(new EmptyRowPolicyStore()),
                new ColumnMaskingProcessor(new InMemoryEnrichedColumnMaskStore()));
    }

    /** Official SDK metadata borrowed from its fixture owner; no data split/scan route is available. */
    private static final class MetadataFixtureHandle implements CatalogHandle {
        private final CatalogDescriptor descriptor;
        private final Function<ConnectorSession, ConnectorMetadata> metadata;
        private CatalogState state;

        MetadataFixtureHandle(CatalogDescriptor descriptor, Function<ConnectorSession, ConnectorMetadata> metadata) {
            this.descriptor = descriptor;
            this.metadata = metadata;
            this.state = descriptor.state();
        }

        @Override public CatalogDescriptor getDescriptor() { return descriptor; }
        @Override public CatalogState getState() { return state; }
        @Override public void setState(CatalogState value) { state = value; }
        @Override public ConnectorMetadata getMetadata(ConnectorSession session) { return metadata.apply(session); }
        @Override public CatalogHealthStatus checkHealth() { return CatalogHealthStatus.healthy(); }
        @Override public void shutdown() { }
        @Override public ConnectorSplitManager getSplitManager() {
            throw new UnsupportedOperationException("Metadata description cannot enumerate data splits");
        }
        @Override public ConnectorPageSourceProvider getPageSourceProvider() {
            throw new UnsupportedOperationException("Metadata description cannot read row data");
        }
    }

    private static final class Results implements AutoCloseable {
        private final RootAllocator allocator = new RootAllocator();
        private final java.util.concurrent.ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        private final CoordinatorResultBuffer buffer = new CoordinatorResultBuffer(scheduler, 60_000L);
        private final CoordinatorResultService service = new CoordinatorResultService(buffer,
                new CoordinatorResultWriter(allocator), new ResultEndpoint("localhost", 9091, "unused", "grpc"),
                ignored -> () -> { });

        List<List<String>> read(DescribeTableTask task, AccessControl access, String sql, List<String> columns)
                throws Exception {
            var context = query();
            var state = new QueryStateMachine();
            var tracker = new CoordinatorTaskTracker();
            var owner = state.bindConnectorAuthority(tracker.openQueryIssuance(context.queryId()));
            try {
                return publish(task, access, sql, columns, context.withQueryAuthority(owner), state);
            } finally {
                if (!state.isTerminal()) state.tryTransition(QueryState.CANCELLED);
                tracker.sealQueryIssuance(context.queryId());
                owner.cleanupMetadata().requireSuccess();
                tracker.retireQueryIssuance(context.queryId());
            }
        }

        private List<List<String>> publish(DescribeTableTask task, AccessControl access, String sql,
                List<String> columns, QuerySession context, QueryStateMachine state) throws Exception {
            var statement = new AntlrSqlParser().parse(sql);
            var factory = new MetadataExecutionFactory(Map.of(DescribeTableStatement.class, task));
            var dispatcher = new StatementDispatcher(new StatementDispatcherContext(service, List.of(factory),
                    List.of(), access));
            var dispatch = dispatcher.tryDispatch(state, statement, context.queryId(), context)
                    .toCompletableFuture().join();
            assertThat(dispatch).isNotNull();
            assertThat(state.status().state()).isEqualTo(QueryState.FINISHED);
            assertThat(state.status().disposition()).isEqualTo(ResultDisposition.STREAM);
            try (var lease = buffer.claim(context.queryId())) {
                assertThat(lease).isNotNull();
                var root = streamedRoot(lease::streamTo);
                assertThat(root.getSchema().getFields()).extracting(field -> field.getName())
                        .containsExactlyElementsOf(columns);
                assertThat(root.getSchema().getFields()).allSatisfy(field -> {
                    assertThat(field.getType()).isEqualTo(ArrowType.Utf8.INSTANCE);
                    if (field.getName().equals("file_storage") || field.getName().equals("write_default")) {
                        assertThat(field.isNullable()).isTrue();
                    }
                });
                var rows = new java.util.ArrayList<List<String>>();
                for (int i = 0; i < root.getRowCount(); i++) {
                    var row = new java.util.ArrayList<String>();
                    for (var vector : root.getFieldVectors()) {
                        Object value = vector.getObject(i);
                        row.add(value == null ? null : value.toString());
                    }
                    rows.add(row);
                }
                return rows;
            }
        }

        void assertRows(DescribeTableTask task, AccessControl access, String sql, List<String> columns,
                List<List<String>> expected) throws Exception {
            assertThat(read(task, access, sql, columns)).as(sql).containsExactlyElementsOf(expected);
        }

        @Override
        public void close() throws InterruptedException {
            service.close();
            scheduler.shutdownNow();
            assertThat(scheduler.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            allocator.close();
        }
    }
}
