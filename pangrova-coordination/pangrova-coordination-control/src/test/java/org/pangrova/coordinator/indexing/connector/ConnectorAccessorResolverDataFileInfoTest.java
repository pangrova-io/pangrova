package org.pangrova.coordinator.indexing.connector;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;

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

/** Commit statistics are optional observations, never a replacement for a selected file inventory. */
@DisplayName("ConnectorAccessorResolver file statistics scope")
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
        assertThatThrownBy(() -> processResolver.resolveFileStatistics(CATALOG, SCHEMA, TABLE, "1", List.of()))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                .hasMessageContaining("reauthorize");
        assertThatThrownBy(processResolver::resolveSnapshotPinProvider)
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class);
    }

    @Test
    void queryScopeCannotReadAnotherCatalogOrSchema() {
        assertThatThrownBy(() -> resolver.resolveFileStatistics("other-catalog", SCHEMA, TABLE, "1", List.of()))
                .isInstanceOf(org.pangrova.security.api.exception.AccessDeniedException.class)
                .hasMessageContaining("catalog");
        assertThatThrownBy(() -> resolver.resolveFileStatistics(CATALOG, "other-schema", TABLE, "1", List.of()))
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
    void preservesMeasuredCountsAndBytesForTheSelectedSnapshot() {
        var paths = List.of("/data/orders_001.parquet", "/data/orders_002.parquet");
        var result = resolver.resolveFileStatistics(CATALOG, SCHEMA, TABLE, "1", paths);

        assertThat(result).containsExactly(
                new DataFileStatistics(paths.get(0), "1", 50_000L, 4_096_000L, List.of()),
                new DataFileStatistics(paths.get(1), "1", 75_000L, 6_144_000L, List.of()));
    }

    @Test
    void missingMeasurementsDoNotCreateZeroRowFiles() {
        var paths = List.of("/data/unknown.parquet", "/data/orders_002.parquet");
        assertThat(resolver.resolveFileStatistics(CATALOG, SCHEMA, TABLE, "1", paths))
                .containsExactly(new DataFileStatistics(paths.get(1), "1", 75_000L, 6_144_000L, List.of()));
    }

    @Test
    void anotherSnapshotCannotSupplyMeasurementsForTheSamePath() {
        var paths = List.of("/data/orders_001.parquet");
        assertThatThrownBy(() -> resolver.resolveFileStatistics(CATALOG, SCHEMA, TABLE, "2", paths))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("commit snapshot");
    }

    @Test
    void snapshotIsRequiredEvenForAnEmptyRequest() {
        assertThatThrownBy(() -> resolver.resolveFileStatistics(CATALOG, SCHEMA, TABLE, " ", List.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("snapshot");
    }

    @Test
    void emptyInputReturnsEmpty() {
        assertThat(resolver.resolveFileStatistics(CATALOG, SCHEMA, TABLE, "1", List.of())).isEmpty();
    }

    @Test
    void oldIndividualCapabilitiesDoNotBecomeScopedAuthority() {
        assertThatThrownBy(() -> resolver.resolve(CATALOG)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("FileSystemAccessor");
        assertThat(resolver.resolveNativeIndexEvaluator(CATALOG)).isNull();
        assertThat(resolver.resolveNativeCapabilities(CATALOG)).isEmpty();
        assertThat(resolver.resolveSnapshotAwareMetadata(CATALOG, SCHEMA, TABLE)).isNull();
    }

    @Test
    void versionlessConnectorCannotSupplyAcceptedSnapshotStatistics() {
        var paths = List.of("/data/orders_001.parquet");
        var versionless = new StubConnectorMetadata();
        assertThat(versionless.getFileStatistics(CATALOG, SCHEMA, TABLE, paths)).hasSize(1);
        assertThat(versionless.getFileStatistics(CATALOG, SCHEMA, TABLE, "1", paths)).isEmpty();
    }

    // ── Stubs ──

    /**
     * Stub Connector that returns a metadata implementation providing known file statistics.
     */
    static final class StubConnector implements Connector {

        @Override
        public ConnectorMetadata getMetadata(ConnectorSession session) {
            return new ExactConnectorMetadata();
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

    static final class ExactConnectorMetadata extends StubConnectorMetadata {
        @Override
        public List<DataFileStatistics> getFileStatistics(String catalogName, String schemaName, String tableName,
                String snapshotId, List<String> dataFilePaths) {
            // The fixture deliberately can return mismatched evidence to exercise the resolver guard.
            return super.getFileStatistics(catalogName, schemaName, tableName, dataFilePaths);
        }
    }

    /**
     * Stub ConnectorMetadata that returns known file statistics.
     */
    static class StubConnectorMetadata implements ConnectorMetadata {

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
        public Optional<org.pangrova.connector.api.metadata.ConnectorIndexCapabilities> getIndexSupport() {
            throw new AssertionError("Legacy consolidated index support must not be used");
        }

        @Override
        public Optional<org.pangrova.connector.api.index.FileSystemAccessor> getFileSystemAccessor() {
            throw new AssertionError("Legacy filesystem accessor must not be used");
        }

        @Override
        public Optional<org.pangrova.connector.api.index.NativeIndexEvaluator> getNativeIndexEvaluator() {
            throw new AssertionError("Legacy evaluator must not be used");
        }

        @Override
        public List<org.pangrova.connector.api.index.NativeIndexCapability> nativeIndexCapabilities() {
            throw new AssertionError("Legacy capability must not be used");
        }

        @Override
        public Optional<org.pangrova.connector.api.index.SnapshotAwareMetadata> getSnapshotAwareMetadata(
                String schemaName, String tableName) {
            throw new AssertionError("Legacy snapshot accessor must not be used");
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
