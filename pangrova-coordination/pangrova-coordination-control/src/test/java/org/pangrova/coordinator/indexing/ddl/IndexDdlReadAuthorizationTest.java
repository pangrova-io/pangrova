package org.pangrova.coordinator.indexing.ddl;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.indexing.build.IndexBuildContext;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.AlterIndexStatement;
import org.pangrova.parser.api.ast.statement.CreateIndexStatement;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.mask.TableColumnMasks;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexDdlReadAuthorizationTest {

    private static final Identifier TABLE = Identifier.of("cat", "sch", "tbl");
    private static final UserIdentity USER = new UserIdentity("alice", Set.of(), Map.of(), Instant.EPOCH);
    private static final QuerySession SESSION =
            new QuerySession("q-index", Map.of(), USER, "tenant-a", java.util.Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());

    private IndexDdlExecutor executor;
    private IndexBuildCoordinator builder;

    @AfterEach
    void close() {
        if (executor != null) {
            executor.close();
        }
        if (builder != null) {
            builder.close();
        }
    }

    @Test
    void tableResolutionRejectsAReplacementDuringConnectorRead() {
        var current = new AtomicReference<CatalogDescriptor>();
        var catalogs = catalogRegistry(table("col1"), current, "getTableMetadata");
        var table = new org.pangrova.connector.api.metadata.table.QualifiedTableName("cat", "sch", "tbl");
        var session = org.pangrova.coordinator.query.session.SessionContextConverter
                .toConnectorSession(SESSION, "cat", "sch");
        try {
            assertThatThrownBy(() -> IndexDdlValidation.resolveTable(table, catalogs, session))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("deployment changed");
            assertThatThrownBy(() -> IndexDdlValidation.resolveScalarTable(table, catalogs, session, 1))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("deployment changed");
        } finally {
            catalogs.shutdown();
        }
    }

    @Test
    void replacementAfterColumnValidationCannotRegisterABuild() {
        var current = new AtomicReference<CatalogDescriptor>();
        var catalogs = catalogRegistry(table("col1"), current, "getScopedIndexSupport");
        try {
            executor = executor(accessControl(new AtomicReference<>(), false, false, false), metadataStore(null),
                    catalogs);
            assertThatThrownBy(() -> executor.executeCreateIndex(create(), SESSION))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("deployment changed");
        } finally {
            catalogs.shutdown();
        }
    }

    @Test
    void createRequiresSelectOnTheExactSourceColumnsBeforeSubmittingBuild() {
        var checkedColumns = new AtomicReference<Set<String>>();
        executor = executor(accessControl(checkedColumns, true, false, false), metadataStore(null));

        assertThatThrownBy(() -> executor.executeCreateIndex(create(), SESSION))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("source SELECT denied");
        assertThat(checkedColumns.get()).containsExactly("col1");
    }

    @Test
    void createRejectsRawReadWhenTheSourceHasARowFilter() {
        executor = executor(accessControl(new AtomicReference<>(), false, true, false), metadataStore(null));

        assertThatThrownBy(() -> executor.executeCreateIndex(create(), SESSION))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("row filter");
    }

    @Test
    void createRejectsRawReadWhenAnIndexedColumnIsMasked() {
        executor = executor(accessControl(new AtomicReference<>(), false, false, true), metadataStore(null));

        assertThatThrownBy(() -> executor.executeCreateIndex(create(), SESSION))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("column mask");
    }

    @Test
    void createChecksTheCanonicalColumnNameWhenTheSqlSpellingDiffers() {
        var checkedColumns = new AtomicReference<Set<String>>();
        executor = executor(accessControl(checkedColumns, false, false, true), metadataStore(null));
        var statement = new CreateIndexStatement("idx", TABLE, List.of("COL1"),
                "BLOOM_FILTER", false, Map.of(), false);

        assertThatThrownBy(() -> executor.executeCreateIndex(statement, SESSION))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("column mask");
        assertThat(checkedColumns.get()).containsExactly("col1");
    }

    @Test
    void createResolvesExactCaseDistinctColumnWithoutBorrowingAnotherField() {
        var checkedColumns = new AtomicReference<Set<String>>();
        executor = executor(accessControl(checkedColumns, true, false, false), metadataStore(null),
                table("value", "Value"));
        var statement = new CreateIndexStatement("idx", TABLE, List.of("Value"),
                "BLOOM_FILTER", false, Map.of(), false);

        assertThatThrownBy(() -> executor.executeCreateIndex(statement, SESSION))
                .isInstanceOf(AccessDeniedException.class).hasMessageContaining("source SELECT denied");
        assertThat(checkedColumns.get()).containsExactly("Value");
    }

    @Test
    void createRejectsAmbiguousCaseInsensitiveFallbackBeforeSourceRead() {
        var checkedColumns = new AtomicReference<Set<String>>();
        executor = executor(accessControl(checkedColumns, false, false, false), metadataStore(null),
                table("value", "Value"));
        var statement = new CreateIndexStatement("idx", TABLE, List.of("VALUE"),
                "BLOOM_FILTER", false, Map.of(), false);

        assertThatThrownBy(() -> executor.executeCreateIndex(statement, SESSION))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class)
                .hasMessageContaining("Ambiguous indexed column");
        assertThat(checkedColumns.get()).isNull();
    }

    @Test
    void staleRebuildCannotSubstituteAnotherCaseDistinctColumn() {
        var existing = new IndexDescriptor("index-1", "idx", "cat", "sch", "tbl", List.of("Value"),
                IndexType.BLOOM_FILTER, Map.of(), IndexState.STALE, "legacy", 0,
                "snap-1", "snap-1", Instant.EPOCH, Instant.EPOCH, "tenant-a");
        var checkedColumns = new AtomicReference<Set<String>>();
        executor = executor(accessControl(checkedColumns, false, false, false), metadataStore(existing),
                table("value"));

        assertThatThrownBy(() -> executor.executeAlterIndex(new AlterIndexStatement("idx", TABLE), SESSION))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class)
                .hasMessageContaining("absent");
        assertThat(checkedColumns.get()).isNull();
    }

    @Test
    void rebuildChecksThePersistedIndexColumnsBeforeReadingSourceFiles() {
        var checkedColumns = new AtomicReference<Set<String>>();
        executor = executor(accessControl(checkedColumns, true, false, false), metadataStore(index()));

        assertThatThrownBy(() -> executor.executeAlterIndex(new AlterIndexStatement("idx", TABLE), SESSION))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("source SELECT denied");
        assertThat(checkedColumns.get()).containsExactly("col1");
    }

    @Test
    void staleRebuildWithChangedFingerprintStillRequiresCurrentRawReadAuthority() {
        var stale = org.pangrova.indexing.descriptor.IndexDescriptorTransitions.transition(
                index().withSourceSchemaFingerprint("a".repeat(64)), IndexState.STALE, Instant.now());
        var checkedColumns = new AtomicReference<Set<String>>();
        executor = executor(accessControl(checkedColumns, true, false, false), metadataStore(stale));

        assertThatThrownBy(() -> executor.executeAlterIndex(new AlterIndexStatement("idx", TABLE), SESSION))
                .isInstanceOf(AccessDeniedException.class)
                .hasMessageContaining("source SELECT denied");
        assertThat(checkedColumns.get()).containsExactly("col1");
    }

    @Test
    void optimisticRebuildRetryDoesNotReuseFingerprintAfterDescriptorColumnRebind() {
        var original = org.pangrova.indexing.descriptor.IndexDescriptorTransitions.transition(
                index().withSourceSchemaFingerprint("a".repeat(64)), IndexState.STALE, Instant.EPOCH);
        var rebound = new IndexDescriptor(original.indexId(), original.indexName(), "cat", "sch", "tbl",
                List.of("col2"), IndexType.BLOOM_FILTER, original.properties(), IndexState.STALE, "schema_evolution",
                0, "snap-1", "snap-1", Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "tenant-a");
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var reservations = new java.util.concurrent.atomic.AtomicInteger();
        IndexMetadataStore store = (IndexMetadataStore) Proxy.newProxyInstance(
                IndexMetadataStore.class.getClassLoader(), new Class<?>[] {IndexMetadataStore.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "findIndexesByTable" -> List.of(reads.getAndIncrement() == 0 ? original : rebound);
                    case "beginIndexGeneration" -> {
                        reservations.incrementAndGet();
                        yield false;
                    }
                    default -> throw new AssertionError("Unexpected metadata access: " + method.getName());
                });
        executor = executor(accessControl(new AtomicReference<>(), false, false, false), store,
                table("col1", "col2"));

        assertThatThrownBy(() -> executor.executeAlterIndex(new AlterIndexStatement("idx", TABLE), SESSION))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class)
                .hasMessageContaining("source binding changed during rebuild");
        assertThat(reservations).hasValue(1);
    }

    @Test
    void createIfNotExistsReturnsTheExistingDescriptorIdentity() {
        executor = executor(accessControl(new AtomicReference<>(), false, false, false),
                metadataStore(index(), true));

        var rows = executor.executeCreateIndex(new CreateIndexStatement(
                "idx", TABLE, List.of("col1"), "BLOOM_FILTER", true, Map.of(), false), SESSION);

        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getString("index_id")).isEqualTo("index-1");
        assertThat(rows.get(0).getString("state")).isEqualTo("READY");
    }

    @Test
    void createUsesStoragePrecisionForTheImmutableBuildFence() {
        var admission = new AtomicReference<IndexDescriptor>();
        IndexMetadataStore store = (IndexMetadataStore) Proxy.newProxyInstance(
                IndexMetadataStore.class.getClassLoader(), new Class<?>[] {IndexMetadataStore.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("registerIndexWithBuildAuthority")) {
                        admission.set((IndexDescriptor) arguments[0]);
                        throw new org.pangrova.indexing.api.exception.IndexAlreadyExistsException(
                                "idx", "cat.sch.tbl");
                    }
                    if (method.getName().equals("findIndexesByTable")) {
                        return List.of(index());
                    }
                    throw new AssertionError("Unexpected metadata access: " + method.getName());
                });
        executor = executor(accessControl(new AtomicReference<>(), false, false, false), store);

        executor.executeCreateIndex(new CreateIndexStatement(
                "idx", TABLE, List.of("col1"), "BLOOM_FILTER", true, Map.of(), false), SESSION);

        assertThat(admission.get()).isNotNull();
        assertThat(admission.get().updatedAt().getNano() % 1000).isZero();
        assertThat(admission.get().createdAt()).isEqualTo(admission.get().updatedAt());
    }

    @Test
    void createRejectsANewIndexWhenAdmissionIsAtCapacity() {
        executor = executorAtCapacity(accessControl(new AtomicReference<>(), false, false, false),
                metadataStore(null));

        assertThatThrownBy(() -> executor.executeCreateIndex(create(), SESSION))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class)
                .hasMessageContaining("Index build admission is at capacity");
    }

    @Test
    void createIfNotExistsIsNotRejectedWhenAdmissionIsAtCapacity() {
        executor = executorAtCapacity(accessControl(new AtomicReference<>(), false, false, false),
                metadataStore(index(), true));

        var rows = executor.executeCreateIndex(new CreateIndexStatement(
                "idx", TABLE, List.of("col1"), "BLOOM_FILTER", true, Map.of(), false), SESSION);

        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getString("index_id")).isEqualTo("index-1");
    }

    @Test
    void showIndexesReturnsTheStablePublicDescriptorContract() {
        executor = executor(accessControl(new AtomicReference<>(), false, false, false), metadataStore(index()));

        var rows = executor.executeShowIndexes(
                new org.pangrova.parser.api.ast.statement.ShowIndexesStatement(TABLE), SESSION);

        assertThat(rows).hasSize(1);
        var row = rows.get(0);
        assertThat(row.columnNames()).containsExactly(
                "index_name", "index_type", "columns", "state", "stale_reason", "created_at",
                "algorithm", "metric", "index_id", "generation", "build_snapshot_id",
                "last_indexed_snapshot_id", "updated_at");
        assertThat(IndexDdlExecutor.SHOW_INDEX_COLUMNS).containsExactlyElementsOf(row.columnNames());
        assertThat(row.getString("index_id")).isEqualTo("index-1");
        assertThat(row.getInt("generation")).isZero();
        assertThat(row.getString("build_snapshot_id")).isEqualTo("snap-1");
        assertThat(row.getString("last_indexed_snapshot_id")).isEqualTo("snap-1");
        assertThat(row.getString("algorithm")).isEmpty();
        assertThat(row.getString("metric")).isEmpty();
    }

    @Test
    void showIndexesUsesStableNameAndIdentityOrdering() {
        executor = executor(accessControl(new AtomicReference<>(), false, false, false),
                metadataStore(List.of(index("index-2"), index("index-1")), false));

        var rows = executor.executeShowIndexes(
                new org.pangrova.parser.api.ast.statement.ShowIndexesStatement(TABLE), SESSION);

        assertThat(rows).extracting(row -> row.getString("index_id"))
                .containsExactly("index-1", "index-2");
    }

    private IndexDdlExecutor executor(AccessControl accessControl, IndexMetadataStore store) {
        return executor(accessControl, store, table("col1"));
    }

    private IndexDdlExecutor executor(AccessControl accessControl, IndexMetadataStore store,
                                      ConnectorTableMetadata table) {
        return executor(accessControl, store, catalogRegistry(table));
    }

    private IndexDdlExecutor executor(AccessControl accessControl, IndexMetadataStore store, CatalogRegistry registry) {
        builder = new IndexBuildCoordinator(new IndexBuildContext(
                new IndexingConfig("index-ddl-authorization", false, null, null),
                null, null, null), null);
        var dependencies = new IndexDdlContext(store, new IndexBuildServices(builder, null),
                registry, new ConnectorAccessorResolver(registry));
        return new IndexDdlExecutor(dependencies, accessControl);
    }

    private IndexDdlExecutor executorAtCapacity(AccessControl accessControl, IndexMetadataStore store) {
        builder = new IndexBuildCoordinator(new IndexBuildContext(
                new IndexingConfig("index-ddl-authorization", false,
                        new org.pangrova.indexing.config.RuntimeConfig(
                                new org.pangrova.indexing.config.BuildConfig(1, 1, 500, 1, 1), null, null),
                        null),
                null, null, null), null);
        builder.pauseBuilds();
        builder.submitBuildTask(index("filler"), List.of(), null, null);
        var registry = catalogRegistry(table("col1"));
        var dependencies = new IndexDdlContext(store, new IndexBuildServices(builder, null),
                registry, new ConnectorAccessorResolver(registry));
        return new IndexDdlExecutor(dependencies, accessControl);
    }

    private static CreateIndexStatement create() {
        return new CreateIndexStatement("idx", TABLE, List.of("col1"),
                "BLOOM_FILTER", false, Map.of(), false);
    }

    private static IndexDescriptor index() {
        return index("index-1");
    }

    private static IndexDescriptor index(String indexId) {
        return new IndexDescriptor(indexId, "idx", "cat", "sch", "tbl", List.of("col1"),
                IndexType.BLOOM_FILTER, Map.of(), IndexState.READY, null, 0,
                "snap-1", "snap-1", Instant.EPOCH, Instant.EPOCH, "tenant-a");
    }

    private static IndexMetadataStore metadataStore(IndexDescriptor descriptor) {
        return metadataStore(descriptor, false);
    }

    private static IndexMetadataStore metadataStore(IndexDescriptor descriptor, boolean duplicate) {
        return metadataStore(descriptor == null ? List.of() : List.of(descriptor), duplicate);
    }

    private static IndexMetadataStore metadataStore(List<IndexDescriptor> descriptors, boolean duplicate) {
        return (IndexMetadataStore) Proxy.newProxyInstance(
                IndexMetadataStore.class.getClassLoader(), new Class<?>[] {IndexMetadataStore.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("findIndexesByTable")) {
                        return descriptors;
                    }
                    if (duplicate && method.getName().equals("registerIndexWithBuildAuthority")) {
                        throw new org.pangrova.indexing.api.exception.IndexAlreadyExistsException(
                                "idx", "cat.sch.tbl");
                    }
                    throw new AssertionError("Unexpected metadata access: " + method.getName());
                });
    }

    private static ConnectorTableMetadata table(String... names) {
        return new ConnectorTableMetadata(new SchemaTableName("sch", "tbl"), List.of(names),
                java.util.Arrays.stream(names).map(name ->
                        new ConnectorTableMetadata.Column(name, PangrovaType.VARCHAR)).toList(), Map.of());
    }

    private static CatalogRegistry catalogRegistry(ConnectorTableMetadata table) {
        return catalogRegistry(table, new AtomicReference<>(), "");
    }

    private static CatalogRegistry catalogRegistry(ConnectorTableMetadata table,
            AtomicReference<CatalogDescriptor> current, String replaceDuring) {
        ConnectorTableHandle tableHandle = new ConnectorTableHandle() {};
        var metadata = (ConnectorMetadata) Proxy.newProxyInstance(
                ConnectorMetadata.class.getClassLoader(), new Class<?>[] {ConnectorMetadata.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals(replaceDuring)) {
                        current.set(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "test-provider",
                                CatalogState.ACTIVE, Map.of(), "", Set.of()));
                    }
                    return switch (method.getName()) {
                        case "getTableHandle" -> tableHandle;
                        case "getTableMetadata" -> table;
                        case "getScopedIndexSupport" -> {
                            var session = (org.pangrova.connector.api.session.ConnectorSession) arguments[0];
                            assertThat(session.getProperties()).containsEntry("tenant_id", "tenant-a");
                            assertThat(session.getCatalog()).contains("cat");
                            assertThat(session.getSchema()).contains("sch");
                            yield java.util.Optional.of(indexSupport());
                        }
                        default -> throw new AssertionError("Unexpected metadata access: " + method.getName());
                    };
                });
        var connector = (Connector) Proxy.newProxyInstance(
                Connector.class.getClassLoader(), new Class<?>[] {Connector.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("getMetadata")) {
                        return metadata;
                    }
                    throw new AssertionError("Unexpected connector access: " + method.getName());
                });
        var descriptor = new CatalogDescriptor("cat", CatalogType.CONNECTOR, "test-provider",
                CatalogState.ACTIVE, Map.of(), "", Set.of());
        CatalogHandle handle = new ConnectorCatalogHandle(descriptor, connector);
        current.set(descriptor);
        return new CatalogRegistry(memoryTableStores(), null) {
            @Override
            public CatalogDescriptor requireVisibleDescriptor(String name, String tenant) {
                assertThat(name).isEqualTo("cat");
                assertThat(tenant).isEqualTo("tenant-a");
                return current.get();
            }

            @Override
            public CatalogHandle getCatalog(String name) {
                assertThat(name).isEqualTo("cat");
                return handle;
            }
        };
    }

    private static org.pangrova.connector.api.metadata.ConnectorIndexCapabilities indexSupport() {
        return new org.pangrova.connector.api.metadata.ConnectorIndexCapabilities() {
            @Override
            public java.util.Optional<org.pangrova.connector.api.index.SnapshotAwareMetadata>
                    getSnapshotAwareMetadata(String schema, String table) {
                assertThat(schema).isEqualTo("sch");
                assertThat(table).isEqualTo("tbl");
                return java.util.Optional.of(snapshot());
            }
        };
    }

    private static org.pangrova.connector.api.index.SnapshotAwareMetadata snapshot() {
        return new org.pangrova.connector.api.index.SnapshotAwareMetadata() {
            @Override public boolean snapshotAppliesDeletes(String snapshotId) {
                return true;
            }

            @Override public java.util.Optional<String> currentSnapshotId() {
                return java.util.Optional.of("snap-1");
            }
            @Override public java.util.Optional<CurrentSnapshotFiles> currentSnapshotFiles() {
                return java.util.Optional.empty();
            }
            @Override public List<org.pangrova.connector.api.index.SnapshotDataFile>
                    listFilesAtSnapshot(String snapshotId) { return List.of(); }
            @Override public org.pangrova.connector.api.enums.SnapshotRelation relation(
                    String left, String right) {
                return org.pangrova.connector.api.enums.SnapshotRelation.SAME;
            }
            @Override public SnapshotAdvance observeAdvance(String from, String to) {
                return SnapshotAdvance.noAdvance(org.pangrova.connector.api.enums.SnapshotRelation.SAME);
            }
            @Override public org.pangrova.connector.api.index.SnapshotFileDelta diffFiles(
                    String from, String to) {
                return new org.pangrova.connector.api.index.SnapshotFileDelta(List.of(), List.of());
            }
        };
    }

    private static AccessControl accessControl(AtomicReference<Set<String>> checkedColumns,
                                               boolean denySelect, boolean rowFilter, boolean columnMask) {
        return (AccessControl) Proxy.newProxyInstance(
                AccessControl.class.getClassLoader(), new Class<?>[] {AccessControl.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "checkCanAlterTable" -> null;
                    case "checkCanSelectFromTable" -> null;
                    case "checkCanSelectFromColumns" -> {
                        @SuppressWarnings("unchecked")
                        Set<String> columns = (Set<String>) arguments[4];
                        checkedColumns.set(columns);
                        if (denySelect) {
                            throw new AccessDeniedException("source SELECT denied");
                        }
                        yield null;
                    }
                    case "getRowFilter" -> rowFilter ? Optional.of("region = 'west'") : Optional.empty();
                    case "getColumnMasks" -> (TableColumnMasks) column ->
                            columnMask && "col1".equals(column) ? Optional.of("NULL") : Optional.empty();
                    default -> throw new AssertionError("Unexpected access check: " + method.getName());
                });
    }
}
