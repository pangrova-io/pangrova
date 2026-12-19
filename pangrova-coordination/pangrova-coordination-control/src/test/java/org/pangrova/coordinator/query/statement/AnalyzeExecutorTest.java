package org.pangrova.coordinator.query.statement;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;

import org.pangrova.metadata.testinfra.TestCatalogRegistry;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.persistence.table.memory.control.InMemoryTableControlStore;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.ownership.TableControlService;
import org.pangrova.table.config.TableControlSettings;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.maintenance.AnalyzeStatement;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.coordinator.task.TestConnectorQuery;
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
import org.pangrova.security.api.exception.AccessDeniedException;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.query.statement.StatementTestSessions.context;

class AnalyzeExecutorTest {

    private TestMetadata metadata;
    private TestCatalogRegistry registry;
    private AnalyzeExecutor executor;

    @BeforeEach
    void setUp() {
        metadata = new TestMetadata();
        metadata.create("default", "orders", "uuid-orders");
        ConnectorHandleFactory factory = descriptor ->
                new ConnectorCatalogHandle(descriptor, new TestConnector(metadata));
        registry = new TestCatalogRegistry(memoryTableStores(), new EmptyCatalogDeployments(), factory, null, null);
        registry.register(new CatalogDescriptor(
                "test_cat", CatalogType.CONNECTOR, "test",
                CatalogState.ACTIVE, Map.of(), "", Set.of()));
        registry.setTableControlService(new TableControlService(
                new InMemoryTableControlStore(), registry::requireCurrentCatalogIdentity,
                new TableControlSettings(true, true, Set.of())));
        executor = new AnalyzeExecutor(registry);
    }

    @Test
    void observedTablesAreRejectedBeforeStatisticsAreRead() {
        assertThatThrownBy(() -> executor.execute(analyze("orders"), context()))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("OBSERVED");
        assertThat(metadata.statisticsReads).isZero();
    }

    @Test
    void replacementCannotSupplyStatisticsForTheOldOwnership() {
        managed("orders", version("v1"));
        metadata.create("default", "orders", "replacement");
        assertThatThrownBy(() -> executor.execute(analyze("orders"), context()))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("identity");
        assertThat(metadata.statisticsReads).isZero();
        assertThat(freshOrdersStatistics()).isEmpty();
    }

    @Test
    void controlAdvanceDuringCollectionDoesNotGetOverwrittenByOlderStatistics() {
        var record = managed("orders", version("v1"));
        metadata.statistics = new TableStatistics(42, 840);
        metadata.onRead = () -> registry.tableControl().observations().observeVersion(record,
                metadata.getTableIdentity(null, new Handle("default.orders")),
                Optional.of(version("v2")), "EXTERNAL", Instant.now());

        assertThatThrownBy(() -> executor.execute(analyze("orders"), context()))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("control record changed");
        assertThat(registry.tableControl().find("test_cat", "default", "orders").orElseThrow().versionToken())
                .isEqualTo("uuid:v2");
        assertThat(freshOrdersStatistics()).isEmpty();
    }

    @Test
    void collectedStatisticsAreBoundToTheStableTableAndObservedVersion() {
        TableControlRecord record = managed("orders", version("v1"));
        metadata.statistics = new TableStatistics(42, 840);

        List<TypedRow> rows = executor.execute(analyze("orders"), context());

        assertThat(metadata.statisticsReads).isEqualTo(1);
        assertThat(rows).singleElement().satisfies(row -> {
            assertThat(row.getString("table")).isEqualTo("default.orders");
            assertThat(row.getRaw("row_count")).isEqualTo(42L);
            assertThat(row.getRaw("data_size")).isEqualTo(840L);
            assertThat(row.getString("version_token")).isEqualTo("uuid:v1");
            assertThat(row.getRaw("stats_version")).isEqualTo(0L);
        });
        var collected = freshOrdersStatistics()
                .orElseThrow();
        assertThat(collected.tableId()).isEqualTo(record.tableId());
        assertThat(collected.versionToken()).isEqualTo("uuid:v1");
    }

    @Test
    void analysisUsesTheAdmittedMetadataUntilTheQueryDrains() {
        managed("orders", version("v1"));
        var query = context();
        var lifecycle = new TestConnectorQuery(query.queryId());
        var owner = lifecycle.authority();
        metadata.statistics = new TableStatistics(42, 840);
        metadata.onRead = () -> assertThat(metadata.activeOwner).isSameAs(owner);
        try {
            executor.execute(analyze("orders"), query.withQueryAuthority(owner));
            assertThat(metadata.activeOwner).isSameAs(owner);
            assertThat(metadata.statisticsReads).isOne();
        } finally {
            lifecycle.seal();
            owner.cleanupMetadata().requireSuccess();
            lifecycle.retire();
        }
        assertThat(metadata.activeOwner).isNull();
    }

    @Test
    void statisticsThatAdvanceTheRecordedVersionAreNotBornStale() {
        managed("orders", version("v1"));
        metadata.version = () -> Optional.of(version("v2"));
        metadata.statistics = new TableStatistics(42, 840);

        executor.execute(analyze("orders"), context());

        assertThat(registry.tableControl().find("test_cat", "default", "orders")).get()
                .extracting(TableControlRecord::versionToken)
                .isEqualTo("uuid:v2");
        assertThat(freshOrdersStatistics())
                .hasValueSatisfying(stats ->
                        assertThat(stats.versionToken()).isEqualTo("uuid:v2"));
    }

    @Test
    void aConcurrentCommitDuringCollectionAbandonsTheRun() {
        managed("orders", version("v1"));
        metadata.version = sequence("v1", "v2");
        metadata.statistics = new TableStatistics(42, 840);

        assertThatThrownBy(() -> executor.execute(analyze("orders"), context()))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class)
                .hasMessageContaining("changed during collection");
        assertThat(freshOrdersStatistics()).isEmpty();
    }

    @Test
    void unknownConnectorStatisticsAreRejectedInsteadOfPersisted() {
        managed("orders", version("v1"));
        metadata.statistics = TableStatistics.UNKNOWN;

        assertThatThrownBy(() -> executor.execute(analyze("orders"), context()))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class)
                .hasMessageContaining("no statistics");
        assertThat(freshOrdersStatistics()).isEmpty();
    }

    @Test
    void statisticsAreRejectedWhenTheConnectorCannotObserveAVersion() {
        managed("orders", version("v1"));
        metadata.version = Optional::empty;
        metadata.statistics = new TableStatistics(42, 840);

        assertThatThrownBy(() -> executor.execute(analyze("orders"), context()))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class)
                .hasMessageContaining("cannot observe a version");
        assertThat(freshOrdersStatistics()).isEmpty();
    }

    private java.util.Optional<org.pangrova.table.api.statistics.TableControlStatistics> freshOrdersStatistics() {
        return registry.tableControl().find("test_cat", "default", "orders").flatMap(registry.tableStatistics()::fresh);
    }

    private TableControlRecord managed(String table, TableVersionToken version) {
        return registry.tableControl().registrations().registerCreated("test_cat", "default", table, "alice",
                metadata.getTableIdentity(null, new Handle("default." + table)),
                Optional.of(version)).orElseThrow();
    }

    private static AnalyzeStatement analyze(String table) {
        return new AnalyzeStatement(Identifier.of("test_cat", "default", table));
    }

    private static TableVersionToken version(String value) {
        return TableVersionToken.of("ICEBERG", "uuid", value);
    }

    private static Supplier<Optional<TableVersionToken>> sequence(String first, String second) {
        AtomicInteger calls = new AtomicInteger();
        return () -> Optional.of(version(calls.getAndIncrement() == 0 ? first : second));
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
        private final Map<String, String> identities = new LinkedHashMap<>();
        private Supplier<Optional<TableVersionToken>> version =
                () -> Optional.of(TableVersionToken.of("ICEBERG", "uuid", "v1"));
        private TableStatistics statistics = TableStatistics.UNKNOWN;
        private ConnectorQueryAuthority activeOwner;
        private int statisticsReads;
        private Runnable onRead = () -> {};

        @Override
        public void beginQuery(ConnectorQueryAuthority authority) {
            assertThat(activeOwner).isNull();
            activeOwner = authority;
        }

        @Override
        public void cleanupQuery(ConnectorQueryAuthority authority) {
            assertThat(activeOwner).isSameAs(authority);
            authority.requireDrained();
            activeOwner = null;
        }

        void create(String schema, String table, String uuid) {
            SchemaTableName name = new SchemaTableName(schema, table);
            tables.put(key(name), new ConnectorTableMetadata(name, List.of("id"), List.of(), Map.of()));
            identities.put(key(name), uuid);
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
            statisticsReads++;
            onRead.run();
            return statistics;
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
                    "ICEBERG", identities.get(key), "s3://bucket/" + key, "schema"));
        }

        @Override
        public Optional<TableVersionToken> observeVersion(ConnectorSession session,
                ConnectorTableHandle handle) {
            return version.get();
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
