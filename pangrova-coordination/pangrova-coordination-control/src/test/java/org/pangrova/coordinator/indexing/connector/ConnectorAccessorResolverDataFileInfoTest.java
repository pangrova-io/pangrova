package org.pangrova.coordinator.indexing.connector;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;

import org.pangrova.indexing.build.DataFileInfo;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.index.statistics.DataFileStatistics;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies that {@link ConnectorAccessorResolver#resolveDataFileInfos} enriches
 * file paths with actual row count, file size, and inferred format from connector
 * file statistics.
 *
 * <p>Regression test for F-INDEX-08: all coordinator build paths previously
 * constructed {@code DataFileInfo} with hardcoded {@code rowCount=0} and
 * {@code sizeBytes=0}, losing connector-provided metadata.</p>
 */
@DisplayName("ConnectorAccessorResolver DataFileInfo enrichment (F-INDEX-08)")
class ConnectorAccessorResolverDataFileInfoTest {

    private static final String CATALOG = "test-catalog";
    private static final String SCHEMA = "db";
    private static final String TABLE = "orders";

    private ConnectorAccessorResolver resolver;
    private ConnectorAccessorResolver processResolver;

    @BeforeEach
    void setUp() {
        CatalogDescriptor descriptor = new CatalogDescriptor(
                CATALOG, CatalogType.CONNECTOR, "test-provider",
                CatalogState.ACTIVE, Map.of(), "", null);

        ConnectorHandleFactory factory = desc ->
                new ConnectorCatalogHandle(desc, new StubConnector());

        CatalogDeploymentRepository metadataStore = new StubCatalogDeployments(descriptor);
        CatalogRegistry registry = new CatalogRegistry(memoryTableStores(),
                metadataStore, factory, null, null);
        registry.initialize();

        processResolver = new ConnectorAccessorResolver(registry);
        resolver = processResolver.forSession(
                org.pangrova.coordinator.query.statement.StatementTestSessions.connector(CATALOG, SCHEMA));
    }

    @Test
    void processResourceCannotReadMetadataWithoutCurrentAuthority() {
        assertThatThrownBy(() -> processResolver.listDataFiles(CATALOG, SCHEMA, TABLE))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                .hasMessageContaining("reauthorize");
        assertThatThrownBy(processResolver::resolveSnapshotPinProvider)
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
    }

    @Test
    void queryScopeCannotReadAnotherCatalogOrSchema() {
        assertThatThrownBy(() -> resolver.listDataFiles("other-catalog", SCHEMA, TABLE))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                .hasMessageContaining("catalog");
        assertThatThrownBy(() -> resolver.resolveFileStatistics(CATALOG, "other-schema", TABLE, List.of()))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                .hasMessageContaining("schema");
    }

    @Test
    void missingTenantCannotBecomeAnAuthorizedIndexScope() {
        ConnectorSession incomplete = new ConnectorSession() {
            @Override
            public java.util.Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                return java.util.Optional.empty();
            }

            @Override public String getUser() { return "authenticated-user"; }
            @Override public Optional<String> getCatalog() { return Optional.of(CATALOG); }
            @Override public Optional<String> getSchema() { return Optional.of(SCHEMA); }
            @Override public Map<String, String> getProperties() { return Map.of(); }
        };
        assertThatThrownBy(() -> processResolver.forSession(incomplete))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
    }

    @Test
    @DisplayName("resolveDataFileInfos populates rowCount and sizeBytes from file statistics")
    void enrichesWithActualMetadata() {
        List<String> paths = List.of(
                "/data/orders_001.parquet",
                "/data/orders_002.parquet");

        List<DataFileInfo> result = resolver.resolveDataFileInfos(
                CATALOG, SCHEMA, TABLE, paths);

        assertThat(result).hasSize(2);

        DataFileInfo first = result.get(0);
        assertThat(first.filePath()).isEqualTo("/data/orders_001.parquet");
        assertThat(first.rowCount()).isEqualTo(50_000L);
        assertThat(first.sizeBytes()).isEqualTo(4_096_000L);
        assertThat(first.format()).isEqualTo("parquet");

        DataFileInfo second = result.get(1);
        assertThat(second.filePath()).isEqualTo("/data/orders_002.parquet");
        assertThat(second.rowCount()).isEqualTo(75_000L);
        assertThat(second.sizeBytes()).isEqualTo(6_144_000L);
        assertThat(second.format()).isEqualTo("parquet");
    }

    @Test
    @DisplayName("resolveDataFileInfos falls back to zero for files not in statistics")
    void fallsBackToZeroForMissingStatistics() {
        List<String> paths = List.of("/data/unknown_file.parquet");

        List<DataFileInfo> result = resolver.resolveDataFileInfos(
                CATALOG, SCHEMA, TABLE, paths);

        assertThat(result).hasSize(1);
        DataFileInfo info = result.get(0);
        assertThat(info.filePath()).isEqualTo("/data/unknown_file.parquet");
        assertThat(info.rowCount()).isZero();
        assertThat(info.sizeBytes()).isZero();
        assertThat(info.format()).isEqualTo("parquet");
    }

    @Test
    @DisplayName("resolveDataFileInfos infers format from file extension")
    void infersFormatFromExtension() {
        List<String> paths = List.of(
                "/data/file.parquet",
                "/data/file.orc",
                "/data/file.avro",
                "/data/file.csv");

        List<DataFileInfo> result = resolver.resolveDataFileInfos(
                CATALOG, SCHEMA, TABLE, paths);

        assertThat(result).extracting(DataFileInfo::format)
                .containsExactly("parquet", "orc", "avro", "unknown");
    }

    @Test
    @DisplayName("listDataFilesDetailed returns enriched DataFileInfo list")
    void listDataFilesDetailedReturnsEnrichedInfo() {
        List<DataFileInfo> result = resolver.listDataFilesDetailed(
                CATALOG, SCHEMA, TABLE);

        assertThat(result).isNotEmpty();
        // The stub connector lists the two parquet files with known stats
        assertThat(result).allSatisfy(info -> {
            assertThat(info.rowCount()).isGreaterThan(0);
            assertThat(info.sizeBytes()).isGreaterThan(0);
            assertThat(info.format()).isEqualTo("parquet");
        });
    }

    @Test
    @DisplayName("resolveDataFileInfos returns empty for empty input")
    void emptyInputReturnsEmpty() {
        List<DataFileInfo> result = resolver.resolveDataFileInfos(
                CATALOG, SCHEMA, TABLE, List.of());

        assertThat(result).isEmpty();
    }

    // ── Stubs ──

    /**
     * Stub Connector that returns a metadata implementation providing known file statistics.
     */
    static final class StubConnector implements Connector {

        @Override
        public ConnectorMetadata getMetadata(ConnectorSession session) {
            return new StubConnectorMetadata();
        }

        @Override
        public ConnectorSplitManager getSplitManager() {
            return null;
        }

        @Override
        public ConnectorPageSourceProvider getPageSourceProvider() {
            return null;
        }
    }

    /**
     * Stub ConnectorMetadata that returns known file statistics and data file list.
     */
    static final class StubConnectorMetadata implements ConnectorMetadata {

        private static final List<DataFileStatistics> KNOWN_STATS = List.of(
                new DataFileStatistics("/data/orders_001.parquet", "1",
                        50_000L, 4_096_000L, List.of()),
                new DataFileStatistics("/data/orders_002.parquet", "1",
                        75_000L, 6_144_000L, List.of()));

        @Override
        public List<DataFileStatistics> getFileStatistics(
                String catalogName, String schemaName, String tableName,
                List<String> dataFilePaths) {
            return KNOWN_STATS.stream()
                    .filter(s -> dataFilePaths.contains(s.dataFilePath()))
                    .toList();
        }

        @Override
        public List<String> listDataFiles(
                String catalogName, String schemaName, String tableName) {
            return List.of("/data/orders_001.parquet", "/data/orders_002.parquet");
        }

        // ── Required abstract methods with no-op implementations ──
        @Override
        public org.pangrova.connector.api.metadata.table.ConnectorTableHandle getTableHandle(
                ConnectorSession session,
                org.pangrova.connector.api.metadata.table.SchemaTableName tableName) {
            return null;
        }

        @Override
        public org.pangrova.connector.api.metadata.table.ConnectorTableMetadata getTableMetadata(
                ConnectorSession session,
                org.pangrova.connector.api.metadata.table.ConnectorTableHandle table) {
            return null;
        }

        @Override
        public Map<String, org.pangrova.connector.api.metadata.table.ColumnHandle> getColumnHandles(
                ConnectorSession session,
                org.pangrova.connector.api.metadata.table.ConnectorTableHandle table) {
            return Map.of();
        }

        @Override
        public org.pangrova.connector.api.metadata.table.TableStatistics getTableStatistics(
                ConnectorSession session,
                org.pangrova.connector.api.metadata.table.ConnectorTableHandle table) {
            return null;
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session) {
            return List.of();
        }

        @Override
        public List<org.pangrova.connector.api.metadata.table.SchemaTableName> listTables(
                ConnectorSession session, Optional<String> schemaName) {
            return List.of();
        }

        @Override
        public void createSchema(
                ConnectorSession session, String schemaName, Map<String, String> properties) {
            throw new UnsupportedOperationException("createSchema not supported");
        }

        @Override
        public Optional<Map<String, String>> schemaProperties(
                ConnectorSession session, String schemaName) {
            throw new SchemaNotFoundException(schemaName);
        }
    }

    /**
     * Minimal CatalogDeploymentRepository that provides the test catalog descriptor.
     */
    static final class StubCatalogDeployments implements CatalogDeploymentRepository {
        @Override
        public java.util.Optional<org.pangrova.metadata.api.catalog.CatalogDescriptor>
                findCatalogDescriptorRevision(String name, String incarnationId, long revision) {
            throw new UnsupportedOperationException("This fixture does not store deployment history");
        }

        private final CatalogDescriptor catalogDescriptor;

        StubCatalogDeployments(CatalogDescriptor catalogDescriptor) {
            this.catalogDescriptor = catalogDescriptor;
        }

        @Override
        public List<CatalogDescriptor> listAllCatalogDescriptors() {
            return List.of(catalogDescriptor);
        }

        @Override public void saveCatalogDescriptor(CatalogDescriptor d) {}
        @Override public Optional<CatalogDescriptor> getCatalogDescriptor(String n) { return Optional.empty(); }
        @Override public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) { throw new UnsupportedOperationException("Read-only catalog fixture"); }

    }
}
