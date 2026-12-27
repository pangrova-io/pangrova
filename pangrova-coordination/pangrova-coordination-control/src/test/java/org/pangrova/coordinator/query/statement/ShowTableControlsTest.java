package org.pangrova.coordinator.query.statement;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority;

import org.pangrova.metadata.testinfra.TestCatalogRegistry;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.coordinator.query.execution.dispatch.task.ShowTableControlsTask;
import org.pangrova.coordinator.result.CoordinatorResultBuffer;
import org.pangrova.coordinator.result.CoordinatorResultService;
import org.pangrova.coordinator.result.CoordinatorResultTestAccess;
import org.pangrova.coordinator.result.CoordinatorResultWriter;
import org.pangrova.query.dispatch.StatementResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.persistence.table.memory.control.InMemoryTableControlStore;
import org.pangrova.table.ownership.TableControlService;
import org.pangrova.table.config.TableControlSettings;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.parser.api.ast.statement.ShowTableControlsStatement;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.query.statement.StatementTestSessions.context;
import static org.pangrova.coordinator.query.statement.StatementTestSessions.executionContext;

class ShowTableControlsTest {

    private final AntlrSqlParser parser = new AntlrSqlParser();
    private TestMetadata metadata;
    private TestCatalogRegistry registry;
    private ShowDescribeExecutor executor;

    @BeforeEach
    void setUp() {
        metadata = new TestMetadata();
        metadata.create("default", "orders", "uuid-orders");
        metadata.create("default", "events", "uuid-events");
        ConnectorHandleFactory factory = descriptor ->
                new ConnectorCatalogHandle(descriptor, new TestConnector(metadata));
        registry = new TestCatalogRegistry(memoryTableStores(), new EmptyCatalogDeployments(), factory, null, null);
        registry.register(new CatalogDescriptor(
                "test_cat", CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of()));
        registry.setTableControlService(new TableControlService(
                new InMemoryTableControlStore(), registry::requireCurrentCatalogIdentity,
                new TableControlSettings(true, true, Set.of())));
        executor = new ShowDescribeExecutor(registry);
    }

    @Test
    void withoutScopeListsPersistedControlRecordsOnly() {
        registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version("orders")));

        List<TypedRow> rows = executor.executeShowTableControls(
                statement("SHOW TABLE CONTROLS"), context());

        assertThat(rows).hasSize(1);
        TypedRow row = rows.get(0);
        assertThat(row.getString("catalog_name")).isEqualTo("test_cat");
        assertThat(row.getString("table_name")).isEqualTo("orders");
        assertThat(row.getString("ownership_mode")).isEqualTo("MANAGED");
        assertThat(row.getString("state")).isEqualTo("ACTIVE");
        assertThat(row.getString("table_id")).isNotBlank();
        assertThat(row.getString("format_table_uuid")).isEqualTo("uuid-orders");
        assertThat(row.getString("version_token")).isEqualTo("uuid-orders:snapshot-1");
    }

    @Test
    void metaModeRejectsStaleCatalogProjectionForUnscopedTableControls() {
        registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version("orders")));
        CatalogMetadataAuthority.CatalogSnapshot stale = new CatalogMetadataAuthority.CatalogSnapshot(
                "test_cat", "stale-incarnation", 999L, "00".repeat(32), "test",
                "CONNECTOR", "ACTIVE", "SERVING", Set.of());
        CatalogMetadataAuthority authority = new CatalogMetadataAuthority() {
            @Override
            public CatalogAccess read(String tenantId, String principal) {
                assertThat(tenantId).isEqualTo("tenant-a");
                assertThat(principal).isEqualTo("statement-user");
                return new CatalogAccess() {
                    @Override
                    public void requireLive() {
                        assertThat(tenantId).isEqualTo("tenant-a");
                        assertThat(principal).isEqualTo("statement-user");
                    }

                    @Override
                    public List<String> visibleCatalogNames() {
                        return List.of("test_cat");
                    }

                    @Override
                    public Optional<CatalogSnapshot> catalog(String name) {
                        return "test_cat".equals(name) ? Optional.of(stale) : Optional.empty();
                    }

                    @Override
                    public boolean canAccessCatalog(String catalog) {
                        return "test_cat".equals(catalog);
                    }

                    @Override
                    public boolean canAccessSchema(String catalog, String schema) {
                        return canAccessCatalog(catalog);
                    }

                    @Override
                    public boolean canShowSchemas(String catalog) {
                        return canAccessCatalog(catalog);
                    }

                    @Override
                    public boolean canShowTables(String catalog, String schema) {
                        return canAccessCatalog(catalog);
                    }

                    @Override
                    public boolean canShowColumns(String catalog, String schema, String table) {
                        return canAccessCatalog(catalog);
                    }

                    @Override
                    public boolean canSelectTable(String catalog, String schema, String table) {
                        return canAccessCatalog(catalog);
                    }
                };
            }
        };
        var metaExecutor = new ShowDescribeExecutor(registry, authority, (tenant, visible) -> {
            throw new AssertionError("Stale local registry must fail before projection verification");
        });

        assertThatThrownBy(() -> metaExecutor.executeShowTableControls(
                statement("SHOW TABLE CONTROLS"), context()))
                .isInstanceOf(org.pangrova.metadata.api.exception.CatalogBackendException.class)
                .hasMessageContaining("Meta catalog baseline projection differs");
    }

    @Test
    void controlledRowsExposeFreshAnalyzeStatistics() {
        registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version("orders")));
        registry.tableStatistics().record("test_cat", "default", "orders",
                new TableStatistics(7, 700), "ANALYZE");

        TypedRow row = executor.executeShowTableControls(
                statement("SHOW TABLE CONTROLS IN test_cat.default.orders"), context()).get(0);

        assertThat(row.getRaw("stats_version")).isEqualTo(0L);
        assertThat(row.getRaw("stats_row_count")).isEqualTo(7L);
        assertThat(row.getRaw("stats_data_size")).isEqualTo(700L);
        assertThat(row.getString("stats_computed_at")).isNotBlank();
    }

    @Test
    void observedRowsReportNoCollectedStatistics() {
        TypedRow row = executor.executeShowTableControls(
                statement("SHOW TABLE CONTROLS IN test_cat.default.events"), context()).get(0);

        assertThat(row.getRaw("stats_version")).isEqualTo(-1L);
        assertThat(row.getRaw("stats_row_count")).isEqualTo(-1L);
        assertThat(row.getString("stats_computed_at")).isNull();
    }

    @Test
    void schemaScopeMergesLiveTablesAsObserved() {
        registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version("orders")));

        List<TypedRow> rows = executor.executeShowTableControls(
                statement("SHOW TABLE CONTROLS IN test_cat.default"), context());

        assertThat(rows).extracting(row -> row.getString("table_name"))
                .containsExactly("events", "orders");
        TypedRow observed = rows.get(0);
        assertThat(observed.getString("ownership_mode")).isEqualTo("OBSERVED");
        assertThat(observed.getString("table_id")).isNull();
        assertThat(observed.getString("version_token")).isNull();
        assertThat(observed.getString("provenance")).isEqualTo("DISCOVERED");
        assertThat(rows.get(1).getString("ownership_mode")).isEqualTo("MANAGED");
    }

    @Test
    void singleTableScopeResolvesObservedIdentityAndVersionLive() {
        List<TypedRow> rows = executor.executeShowTableControls(
                statement("SHOW TABLE CONTROLS IN test_cat.default.events"), context());

        assertThat(rows).hasSize(1);
        TypedRow row = rows.get(0);
        assertThat(row.getString("ownership_mode")).isEqualTo("OBSERVED");
        assertThat(row.getString("format")).isEqualTo("ICEBERG");
        assertThat(row.getString("format_table_uuid")).isEqualTo("uuid-events");
        assertThat(row.getString("version_token")).isEqualTo("uuid-events:snapshot-1");
    }

    @Test
    void controlledRecordStaysVisibleWhenTheCatalogNoLongerHasTheTable() {
        registry.tableControl().registrations().registerCreated("test_cat", "default", "gone", "alice",
                Optional.of(new TableIdentity("ICEBERG", "uuid-gone", "s3://bucket/gone", "schema")),
                Optional.empty());

        List<TypedRow> rows = executor.executeShowTableControls(
                statement("SHOW TABLE CONTROLS IN test_cat.default"), context());

        assertThat(rows).extracting(row -> row.getString("table_name"))
                .containsExactly("events", "gone", "orders");
        TypedRow gone = rows.get(1);
        assertThat(gone.getString("ownership_mode")).isEqualTo("MANAGED");
        assertThat(gone.getString("state")).isEqualTo("ACTIVE");
    }

    @Test
    void emptyAndPopulatedTableControlsKeepActualArrowTypes() throws Exception {
        var task = new ShowTableControlsTask(executor);
        var all = statement("SHOW TABLE CONTROLS");
        assertArrowSchema(task.execute(all, executionContext()), List.of(), List.of());

        registry.tableControl().registrations().registerCreated("test_cat", "default", "orders", "alice",
                Optional.of(identity("orders")), Optional.of(version("orders")));
        registry.tableStatistics().record("test_cat", "default", "orders",
                new TableStatistics(7, 700), "ANALYZE");
        assertArrowSchema(task.execute(all, executionContext()), List.of(7L), List.of(700L));
        var scoped = statement("SHOW TABLE CONTROLS IN test_cat.default");
        assertArrowSchema(task.execute(scoped, executionContext()), List.of(-1L, 7L), List.of(-1L, 700L));
    }

    private static void assertArrowSchema(StatementResult result, List<Long> expectedRows,
            List<Long> expectedBytes) throws Exception {
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var buffer = new CoordinatorResultBuffer(scheduler, 60_000L);
        try (var allocator = new RootAllocator();
                var service = new CoordinatorResultService(buffer, new CoordinatorResultWriter(allocator),
                        new ResultEndpoint("localhost", 9091, "fixture", "grpc"), ignored -> () -> {})) {
            String query = UUID.randomUUID().toString();
            service.dispatchControlPlaneRows(query, result.rows(), result.columnNames(), result.columnTypes());
            try (var reader = buffer.claim(query)) {
                var root = CoordinatorResultTestAccess.streamedRoot(reader::streamTo);
                assertThat(root.getSchema().getFields()).extracting(field -> field.getName()).containsExactly(
                        "catalog_name", "schema_name", "table_name", "ownership_mode", "state",
                        "table_id", "format", "format_table_uuid", "version_token",
                        "metadata_revision", "provenance", "updated_at",
                        "stats_version", "stats_row_count", "stats_data_size", "stats_computed_at");
                var numeric = Set.of("metadata_revision", "stats_version", "stats_row_count", "stats_data_size");
                assertThat(root.getSchema().getFields()).allSatisfy(field ->
                        assertThat(field.getType()).as("Arrow type of %s", field.getName()).isEqualTo(
                                numeric.contains(field.getName()) ? new ArrowType.Int(64, true) : ArrowType.Utf8.INSTANCE));
                assertThat(root.getRowCount()).isEqualTo(expectedRows.size());
                var rowCounts = (BigIntVector) root.getVector("stats_row_count");
                var dataSizes = (BigIntVector) root.getVector("stats_data_size");
                for (int index = 0; index < root.getRowCount(); index++) {
                    assertThat(rowCounts.get(index)).isEqualTo(expectedRows.get(index));
                    assertThat(dataSizes.get(index)).isEqualTo(expectedBytes.get(index));
                }
            }
        } finally {
            scheduler.shutdownNow();
            assertThat(scheduler.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private ShowTableControlsStatement statement(String sql) {
        return (ShowTableControlsStatement) parser.parse(sql);
    }

    private static TableIdentity identity(String table) {
        return new TableIdentity("ICEBERG", "uuid-" + table, "s3://bucket/" + table, "schema");
    }

    private static TableVersionToken version(String table) {
        return TableVersionToken.of("ICEBERG", "uuid-" + table, "snapshot-1");
    }

    private static final class TestConnector implements Connector {
        private final ConnectorMetadata metadata;

        TestConnector(ConnectorMetadata metadata) {
            this.metadata = metadata;
        }

        @Override public ConnectorMetadata getMetadata(ConnectorSession s) { return metadata; }
        @Override public ConnectorSplitManager getSplitManager() { return null; }
        @Override public ConnectorPageSourceProvider getPageSourceProvider() { return null; }
    }

    private static final class TestMetadata implements ConnectorMetadata {

        private final Map<String, ConnectorTableMetadata> tables = new LinkedHashMap<>();
        private final Map<String, String> uuids = new LinkedHashMap<>();

        void create(String schema, String table, String uuid) {
            SchemaTableName name = new SchemaTableName(schema, table);
            tables.put(key(name), new ConnectorTableMetadata(name, List.of("id"), List.of(), Map.of()));
            uuids.put(key(name), uuid);
        }

        private static String key(SchemaTableName name) {
            return name.schema() + "." + name.table();
        }

        @Override
        public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName name) {
            return tables.containsKey(key(name)) ? new Handle(key(name)) : null;
        }

        @Override
        public ConnectorTableMetadata getTableMetadata(ConnectorSession session,
                ConnectorTableHandle handle) {
            return tables.get(((Handle) handle).key);
        }

        @Override
        public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session,
                ConnectorTableHandle handle) {
            return Map.of();
        }

        @Override
        public TableStatistics getTableStatistics(ConnectorSession session,
                ConnectorTableHandle handle) {
            return TableStatistics.UNKNOWN;
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session) {
            return List.of("default");
        }

        @Override
        public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema) {
            return tables.values().stream().map(ConnectorTableMetadata::table).toList();
        }

        @Override
        public void createSchema(ConnectorSession session, String schemaName, Map<String, String> properties) {
            throw new UnsupportedOperationException("createSchema not supported");
        }

        @Override
        public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String schemaName) {
            if (!listSchemaNames(session).contains(schemaName)) {
                throw new SchemaNotFoundException(schemaName);
            }
            return Optional.empty();
        }

        @Override
        public Optional<TableIdentity> getTableIdentity(ConnectorSession session,
                ConnectorTableHandle handle) {
            String key = ((Handle) handle).key;
            return Optional.of(new TableIdentity(
                    "ICEBERG", uuids.get(key), "s3://bucket/" + key, "schema"));
        }

        @Override
        public Optional<TableVersionToken> observeVersion(ConnectorSession session,
                ConnectorTableHandle handle) {
            String key = ((Handle) handle).key;
            return Optional.of(TableVersionToken.of("ICEBERG", uuids.get(key), "snapshot-1"));
        }
    }

    private record Handle(String key) implements ConnectorTableHandle { }

    private static final class EmptyCatalogDeployments implements CatalogDeploymentRepository {
        @Override
        public java.util.Optional<org.pangrova.metadata.api.catalog.CatalogDescriptor>
                findCatalogDescriptorRevision(String name, String incarnationId, long revision) {
            throw new UnsupportedOperationException("This fixture does not store deployment history");
        }

        private final Map<String, CatalogDescriptor> descriptors = new LinkedHashMap<>();

        @Override public void saveCatalogDescriptor(CatalogDescriptor d) { descriptors.put(d.name(), d); }
        @Override public Optional<CatalogDescriptor> getCatalogDescriptor(String n) { return Optional.ofNullable(descriptors.get(n)); }
        @Override public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) { return descriptors.entrySet().removeIf(entry -> entry.getValue().identity().equals(expected)); }
        @Override public java.util.List<CatalogDescriptor> listAllCatalogDescriptors() { return java.util.List.of(); }

    }
}
