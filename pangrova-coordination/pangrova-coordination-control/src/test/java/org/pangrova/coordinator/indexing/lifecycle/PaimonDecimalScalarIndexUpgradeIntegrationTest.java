package org.pangrova.coordinator.indexing.lifecycle;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.index.predicate.InList;
import org.pangrova.connector.api.index.predicate.RangeQuery;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.connector.paimon.index.PaimonSnapshotAwareMetadata;
import org.pangrova.connector.paimon.type.PaimonTypeMapper;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DeferredSnapshotPinProvider;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.IndexDdlContext;
import org.pangrova.coordinator.indexing.ddl.IndexDdlExecutor;
import org.pangrova.coordinator.indexing.ddl.IndexSourceAuthority;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.evolution.IndexSchemaRebuildPolicy;
import org.pangrova.indexing.api.strategy.IndexStrategyProvider;
import org.pangrova.indexing.build.BuildMappingPersister;
import org.pangrova.indexing.build.DataFileInfo;
import org.pangrova.indexing.build.IndexBuildContext;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.config.ConsistencyConfig;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.config.LifecycleConfig;
import org.pangrova.indexing.storage.IndexStorageManager;
import org.pangrova.indexing.strategies.bitmap.provider.BitmapStrategyProvider;
import org.pangrova.indexing.strategies.bloom.provider.BloomFilterStrategyProvider;
import org.pangrova.indexing.strategies.btree.provider.BTreeStrategyProvider;
import org.pangrova.indexing.strategies.hash.provider.HashStrategyProvider;
import org.pangrova.indexing.strategy.IndexEngineRegistry;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.statement.AlterIndexStatement;
import org.pangrova.parser.api.ast.statement.CreateIndexStatement;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Actual Paimon decimal SDK records, PostgreSQL generation fences and JVM artifact oracle. */
class PaimonDecimalScalarIndexUpgradeIntegrationTest {
    private static final String TENANT = "paimon-decimal";
    private static final String LEGACY = "legacy-decimal";
    private static final String TEMPORAL = "legacy-date";
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");
    private static final Identifier SDK_TABLE = Identifier.create("db", "items");
    private static final org.pangrova.parser.api.ast.Identifier SQL_TABLE =
            org.pangrova.parser.api.ast.Identifier.of("cat", "db", "items");
    private static final int PRECISION = 38;
    private static final int SCALE = 10;
    private static final BigDecimal A = new BigDecimal("12345678901234567890.1234567890");
    private static final BigDecimal B = new BigDecimal("12345678901234567890.1234567891");
    private static final BigDecimal C = new BigDecimal("-98765432109876543210.0000000001");
    private static final BigDecimal D = new BigDecimal("100.0000000000");
    private static final BigDecimal E = new BigDecimal("99999999999999999999.9999999999");
    private static final List<BigDecimal> INITIAL = Arrays.asList(A, B, C, D, null);
    private static final List<IndexStrategyProvider> STRATEGIES = List.of(
            new BloomFilterStrategyProvider(), new BTreeStrategyProvider(),
            new HashStrategyProvider(), new BitmapStrategyProvider());

    @TempDir Path directory;

    @Test
    void exactDecimalKeysRebuildOldScalarProvenanceAndRejectUnqualifiedTypes() throws Exception {
        exercise(SharedPostgresContainer.migratedDataSource("paimon_decimal_upgrade"));
    }

    @Test
    void exactEmptyPublicationRepairsAndFirstAppendPreservesDecimalValues() throws Exception {
        exerciseEmpty(SharedPostgresContainer.migratedDataSource("paimon_empty_index"), false);
    }

    @Test
    void recreatedEmptyPaimonSourceRequiresExplicitRebuild() throws Exception {
        exerciseEmpty(SharedPostgresContainer.migratedDataSource("paimon_empty_recreate"), true);
    }

    private void exerciseEmpty(DataSource dataSource, boolean recreate) throws Exception {
        String warehouse = directory.resolve("empty-wh").toUri().toString();
        var options = new Options();
        options.setString("warehouse", warehouse);
        var indexes = new JdbcIndexMetadataStore(dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        GenerationAuthorityFixtures.provision(dataSource, TENANT, "builder",
                DeferredAuthorizationScope.raw(TABLE, Set.of("amount", "day"), TABLE));
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            var schema = Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("amount", DataTypes.DECIMAL(PRECISION, SCALE))
                    .column("day", DataTypes.DATE()).option("bucket", "-1").build();
            catalog.createTable(SDK_TABLE, schema, false);
            var connector = new PaimonConnectorFactory().create("cat", Map.of("warehouse", warehouse,
                    "temp-dir", directory.resolve("empty-spill").toString()), Optional::empty);
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(dataSource),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            var resolver = new ConnectorAccessorResolver(registry);
            var providers = new IndexEngineRegistry(STRATEGIES);
            var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(providers.providers()), true);
            try (var builds = new IndexBuildCoordinator(new IndexBuildContext(config(true), providers,
                    new IndexStorageManager(), serializer, new JdbcIndexBuildClaimRepository(dataSource),
                    new MetadataBackedGenerationChecker(indexes),
                    new DeferredSnapshotPinProvider(indexes, null, resolver), null), null)) {
                var services = new IndexBuildServices(builds, null);
                var fixture = new Fixture(dataSource, indexes, services, resolver, serializer,
                        new IndexDdlContext(indexes, services, registry, resolver));
                createQualified(fixture.ddl());
                String id = indexes.findIndexesByTable(TENANT, "cat", "db", "items").stream()
                        .filter(index -> index.indexType() == IndexType.BTREE).findFirst().orElseThrow().indexId();
                var old = indexes.findActiveIndexGeneration(id).orElseThrow();
                assertThat(old.sourceSnapshot()).isEmpty();
                if (recreate) {
                    var original = ((FileStoreTable) catalog.getTable(SDK_TABLE)).uuid();
                    catalog.dropTable(SDK_TABLE, false); // Only test-owned empty fixture.
                    catalog.createTable(SDK_TABLE, schema, false);
                    assertThat(((FileStoreTable) catalog.getTable(SDK_TABLE)).uuid()).isNotEqualTo(original);
                    try (var maintenance = checker(fixture, true)) {
                        maintenance.checkAll();
                        EmptyScalarLifecycleAssertions.assertQuarantined(dataSource, indexes, old);
                        write(catalog, 1, List.of(A));
                        maintenance.checkAll();
                        EmptyScalarLifecycleAssertions.assertQuarantined(dataSource, indexes, old);
                    }
                    return;
                }
                var repaired = EmptyScalarLifecycleAssertions.repair(dataSource, indexes, id,
                        automatic -> checker(fixture, automatic));
                write(catalog, 1, INITIAL);
                assertThat(readAmounts(catalog)).containsExactlyInAnyOrderElementsOf(INITIAL);
                var metadata = new PaimonSnapshotAwareMetadata(catalog.getTable(SDK_TABLE));
                String snapshot = metadata.currentSnapshotId().orElseThrow();
                var files = metadata.listFilesAtSnapshot(snapshot);
                assertThat(files).hasSize(1);
                try (var handler = new IndexCommitHandler(new IndexCommitContext(indexes, services, resolver), null,
                        new MaintenanceLeaderElection(new InMemoryDistributedLease(), "paimon-empty-events"), 16)) {
                    handler.onCommit(new org.pangrova.connector.api.index.CommitEvent(TENANT, "cat", "db", "items",
                            List.of(files.get(0).path()), List.of(), Instant.now(), snapshot,
                            org.pangrova.connector.api.enums.CommitEventType.APPEND,
                            Sha256Digests.sha256Hex("empty:" + snapshot)));
                    handler.pollCommitLogOnce();
                }
                verifyIndex(fixture, id, snapshot, repaired.generation() + 1, Map.of(files.get(0).path(), INITIAL));
                EmptyScalarLifecycleAssertions.assertRetained(dataSource, id, repaired.generation(), "RETIRED");
                var pins = IndexSourceAuthority.forDescriptor(indexes, services, resolver,
                        indexes.findIndex(id).orElseThrow()).resolveSnapshotPinProvider();
                assertThat(pins.getSnapshotPinsForIndex("cat", "db", "items", id)).isNotEmpty();
            } finally {
                registry.shutdown();
            }
        }
    }

    void exercise(DataSource dataSource) throws Exception {
        String warehouse = directory.resolve("warehouse").toUri().toString();
        var options = new Options();
        options.setString("warehouse", warehouse);
        var indexes = new JdbcIndexMetadataStore(dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        GenerationAuthorityFixtures.provision(dataSource, TENANT, "builder",
                DeferredAuthorizationScope.raw(TABLE, Set.of("amount", "day"), TABLE));
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(SDK_TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("amount", DataTypes.DECIMAL(PRECISION, SCALE))
                    .column("day", DataTypes.DATE()).option("bucket", "-1").build(), false);
            write(catalog, 1, INITIAL);
            assertThat(readAmounts(catalog)).containsExactlyInAnyOrderElementsOf(INITIAL);
            var metadata = new PaimonSnapshotAwareMetadata(catalog.getTable(SDK_TABLE));
            String snapshot = metadata.currentSnapshotId().orElseThrow();
            var files = metadata.listFilesAtSnapshot(snapshot);
            assertThat(files).singleElement().satisfies(file -> assertThat(file.rowCount()).isEqualTo(INITIAL.size()));
            var connector = new PaimonConnectorFactory().create("cat", Map.of(
                    "warehouse", warehouse, "temp-dir", directory.resolve("spill").toString()), Optional::empty);
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(dataSource),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            var resolver = new ConnectorAccessorResolver(registry);
            var config = config(true);
            var providers = new IndexEngineRegistry(STRATEGIES);
            var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(providers.providers()), true);
            try (var builds = new IndexBuildCoordinator(new IndexBuildContext(config, providers,
                    new IndexStorageManager(), serializer, new JdbcIndexBuildClaimRepository(dataSource),
                    new MetadataBackedGenerationChecker(indexes),
                    new DeferredSnapshotPinProvider(indexes, null, resolver), null), null)) {
                var services = new IndexBuildServices(builds, null);
                var ddl = new IndexDdlContext(indexes, services, registry, resolver);
                var context = new Fixture(dataSource, indexes, services, resolver, serializer, ddl);
                seedLegacy(context, catalog, LEGACY, "amount", snapshot, files.get(0));
                seedLegacy(context, catalog, TEMPORAL, "day", snapshot, files.get(0));
                verifyUpgrade(context, snapshot, files.get(0));
                createQualified(context.ddl());
                verifyAppend(context, catalog, metadata, snapshot, files.get(0));
            } finally {
                registry.shutdown();
            }
        }
    }

    private record Fixture(DataSource database, JdbcIndexMetadataStore indexes, IndexBuildServices services,
                           ConnectorAccessorResolver resolver, IndexSerializer serializer, IndexDdlContext ddl) {}

    private void verifyUpgrade(Fixture fixture, String snapshot, SnapshotDataFile first) throws Exception {
        var indexes = fixture.indexes();
        var old = indexes.findActiveIndexGeneration(LEGACY).orElseThrow();
        var oldMapping = indexes.getIndexFileMappings(LEGACY).get(0);
        var oldData = readArtifact(fixture.serializer(), oldMapping);
        // Historical writer emitted one null per non-null Decimal value.
        assertThat(new BloomFilterStrategyProvider().evaluate(oldData, new EqualTo("amount", A)))
                .isEqualTo(IndexEvalResult.SKIP);
        var descriptor = indexes.findIndex(LEGACY).orElseThrow();
        var pins = IndexSourceAuthority.forDescriptor(indexes, fixture.services(), fixture.resolver(), descriptor)
                .resolveSnapshotPinProvider();
        var priorPins = pins.getSnapshotPinsForIndex("cat", "db", "items", LEGACY);
        assertThat(priorPins).isNotEmpty();
        assertThat(selectable(indexes, snapshot, "amount")).isEmpty();
        assertThat(selectable(indexes, snapshot, "day")).isEmpty();

        try (var disabled = checker(fixture, false)) {
            disabled.checkAll();
        }
        for (String id : List.of(LEGACY, TEMPORAL)) {
            var stale = indexes.findIndex(id).orElseThrow();
            assertThat(stale.state()).isEqualTo(IndexState.STALE);
            assertThat(stale.staleReason()).isEqualTo(IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
        }
        assertThat(indexes.findActiveIndexGeneration(LEGACY)).contains(old);
        try (var enabled = checker(fixture, true)) {
            enabled.checkAll();
            assertThat(selectable(indexes, snapshot, "amount")).isEmpty();
            var parked = indexes.findIndex(TEMPORAL).orElseThrow();
            assertThat(parked.state()).isEqualTo(IndexState.STALE);
            assertThat(parked.staleReason()).isEqualTo(IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
            assertThat(indexes.getIndexFileMappings(TEMPORAL)).hasSize(1);
            enabled.checkAll();
            assertThat(indexes.findIndex(TEMPORAL)).contains(parked);
        }
        try (var ddl = new IndexDdlExecutor(fixture.ddl(), null)) {
            ddl.executeAlterIndex(new AlterIndexStatement(LEGACY, SQL_TABLE), session());
        }
        assertThat(selectable(indexes, snapshot, "amount")).containsExactly(LEGACY);
        assertThat(selectable(indexes, snapshot, "day")).isEmpty();
        verifyIndex(fixture, LEGACY, snapshot, 1, Map.of(first.path(), INITIAL));
        assertThat(indexes.getIndexFileMappings(LEGACY)).contains(oldMapping);
        assertThat(pins.getSnapshotPinsForIndex("cat", "db", "items", LEGACY)).containsAll(priorPins);
        try (var ddl = new IndexDdlExecutor(fixture.ddl(), null)) {
            assertThatThrownBy(() -> ddl.executeCreateIndex(
                    new CreateIndexStatement("bad-date", SQL_TABLE, List.of("day"),
                            "BLOOM_FILTER", false, Map.of(), true), session()))
                    .hasMessageContaining("not compatible");
            assertThatThrownBy(() -> ddl.executeAlterIndex(new AlterIndexStatement(TEMPORAL, SQL_TABLE), session()))
                    .hasMessageContaining("not compatible");
        }
    }

    private static void createQualified(IndexDdlContext context) {
        try (var ddl = new IndexDdlExecutor(context, null)) {
            for (IndexType type : List.of(IndexType.BTREE, IndexType.HASH, IndexType.BITMAP)) {
                ddl.executeCreateIndex(new CreateIndexStatement(type.name(), SQL_TABLE,
                        List.of("amount"), type.name(), false, Map.of(), true), session());
            }
        }
    }

    private void verifyAppend(Fixture fixture, Catalog catalog, PaimonSnapshotAwareMetadata metadata,
                              String snapshot, SnapshotDataFile first) throws Exception {
        var indexes = fixture.indexes();
        var qualified = selectable(indexes, snapshot, "amount");
        assertThat(qualified).hasSize(4);
        Map<String, String> priorPaths = new java.util.HashMap<>();
        for (String id : qualified) {
            int generation = id.equals(LEGACY) ? 1 : 0;
            verifyIndex(fixture, id, snapshot, generation, Map.of(first.path(), INITIAL));
            priorPaths.put(id, indexes.getIndexFileMappings(id).stream()
                    .filter(mapping -> mapping.generation() == generation).findFirst().orElseThrow().indexFilePath());
        }
        write(catalog, 6, List.of(E));
        var all = new ArrayList<>(INITIAL);
        all.add(E);
        assertThat(readAmounts(catalog)).containsExactlyInAnyOrderElementsOf(all);
        String appended = metadata.currentSnapshotId().orElseThrow();
        var delta = metadata.diffFiles(snapshot, appended);
        assertThat(delta.added()).hasSize(1);
        assertThat(delta.removed()).isEmpty();
        try (var checker = checker(fixture, true)) {
            checker.checkAll();
        }
        for (String id : qualified) {
            int generation = id.equals(LEGACY) ? 2 : 1;
            verifyIndex(fixture, id, appended, generation,
                    Map.of(first.path(), INITIAL, delta.added().get(0).path(), List.of(E)));
            assertThat(indexes.getIndexFileMappings(id).stream()
                    .filter(mapping -> mapping.generation() == generation && mapping.dataFilePath().equals(first.path()))
                    .findFirst().orElseThrow().indexFilePath()).isEqualTo(priorPaths.get(id));
        }
        var missingPath = delta.added().get(0).path();
        ScalarCoverageRepairAssertions.verifyRepair(indexes, fixture.services(), fixture.resolver(),
                LEGACY, missingPath, automatic -> checker(fixture, automatic), true);
        verifyIndex(fixture, LEGACY, appended, 3, Map.of(first.path(), INITIAL, missingPath, List.of(E)));
        var concurrentId = qualified.stream().filter(id ->
                indexes.findIndex(id).orElseThrow().indexType() == IndexType.BTREE).findFirst().orElseThrow();
        ScalarCoverageRepairAssertions.verifyConcurrentTransition(indexes, concurrentId, missingPath,
                store -> checker(fixture, store, false));
    }

    private static void verifyIndex(Fixture fixture, String indexId, String snapshot, int generation,
                                    Map<String, List<BigDecimal>> expected) throws Exception {
        var indexes = fixture.indexes();
        var descriptor = indexes.findIndex(indexId).orElseThrow();
        assertThat(descriptor.state()).isEqualTo(IndexState.READY);
        assertThat(descriptor.generation()).isEqualTo(generation);
        assertThat(indexes.findActiveIndexGeneration(indexId)).hasValueSatisfying(active -> {
            assertThat(active.sourceSnapshot()).isEqualTo(snapshot);
            assertThat(active.format().writerBuildId()).isEqualTo(IndexGenerationFormat.EXACT_SCALAR_SOURCE_OWNER_WRITER);
        });
        var mappings = indexes.getIndexFileMappings(indexId).stream()
                .filter(mapping -> mapping.generation() == generation).toList();
        assertThat(mappings).extracting(IndexFileMapping::dataFilePath)
                .containsExactlyInAnyOrderElementsOf(expected.keySet());
        var provider = STRATEGIES.stream().filter(strategy -> strategy.supportedType() == descriptor.indexType())
                .findFirst().orElseThrow();
        for (var mapping : mappings) {
            var values = expected.get(mapping.dataFilePath());
            assertThat(mapping.rowCount()).isEqualTo(values.size());
            verifyPredicates(provider, readArtifact(fixture.serializer(), mapping), values);
        }
    }

    private static void verifyPredicates(IndexStrategyProvider provider, org.pangrova.indexing.api.data.IndexData data,
                                         List<BigDecimal> values) {
        List<BigDecimal> probes = List.of(A.stripTrailingZeros(), A.setScale(15), B, C, D.stripTrailingZeros(), E,
                B.add(new BigDecimal("0.0000000001")), BigDecimal.ZERO);
        for (BigDecimal probe : probes) {
            boolean present = values.stream().filter(java.util.Objects::nonNull)
                    .anyMatch(value -> value.compareTo(probe) == 0);
            var result = provider.evaluate(data, new EqualTo("amount", probe));
            if (present) {
                assertThat(result).as(provider.supportedType() + " matching " + probe).isEqualTo(IndexEvalResult.KEEP);
            } else if (provider.supportedType() != IndexType.BLOOM_FILTER) {
                assertThat(result).as(provider.supportedType() + " absent " + probe).isEqualTo(IndexEvalResult.SKIP);
            }
        }
        for (BigDecimal value : values) {
            if (value == null) continue;
            assertThat(provider.evaluate(data, new InList("amount", List.of(value.setScale(15), BigDecimal.ZERO))))
                    .isEqualTo(IndexEvalResult.KEEP);
            if (provider.supportedType() == IndexType.BTREE) {
                assertThat(provider.evaluate(data, new RangeQuery("amount", value, value, true, true)))
                        .isEqualTo(IndexEvalResult.KEEP);
            }
        }
    }

    private static org.pangrova.indexing.api.data.IndexData readArtifact(IndexSerializer serializer,
                                                                         IndexFileMapping mapping) throws Exception {
        byte[] bytes = Files.readAllBytes(Path.of(URI.create(mapping.indexFilePath())));
        assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(mapping.checksum());
        return serializer.deserialize(bytes).orElseThrow();
    }

    private static void seedLegacy(Fixture fixture, Catalog catalog, String id, String column,
                                   String snapshot, SnapshotDataFile file) throws Exception {
        var table = (FileStoreTable) catalog.getTable(SDK_TABLE);
        String fingerprint = IndexSchemaFingerprint.of(List.of(column),
                PaimonTypeMapper.toPangrovaColumns(table.rowType(), table.options()));
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        var descriptor = new IndexDescriptor(id, id, "cat", "db", "items", List.of(column),
                IndexType.BLOOM_FILTER, Map.of(), IndexState.BUILDING, null, 0, snapshot, null, now, now, TENANT)
                .withSourceSchemaFingerprint(fingerprint);
        fixture.indexes().registerIndexWithBuildAuthority(descriptor, "builder");
        var accessors = IndexSourceAuthority.forDescriptor(
                fixture.indexes(), fixture.services(), fixture.resolver(), descriptor);
        // Reconstruct the historical null-only writer under the exact real pin,
        // row count and mapping lifecycle; its bytes must not be relabeled.
        ColumnValueReader legacy = new ColumnValueReader() {
            @Override public RowCursor readColumns(String path, List<String> columns) {
                var rows = Collections.nCopies(Math.toIntExact(file.rowCount()),
                        Collections.<Comparable<?>>singletonList(null)).iterator();
                return new RowCursor() {
                    private boolean drained;
                    @Override public boolean hasNext() { return rows.hasNext(); }
                    @Override public List<Comparable<?>> next() { return rows.next(); }
                    @Override public boolean isDrained() { return drained; }
                    @Override public void close() { drained = true; }
                };
            }
            @Override public void close() {}
        };
        var result = fixture.services().dataSkipping().submitBuildTask(descriptor,
                List.of(new DataFileInfo(file.path(), file.rowCount(), file.sizeBytes(), file.format())),
                accessors.resolve("cat"), legacy,
                accessors.validateSelectedSourceOwner("cat", accessors.selectScalarRead(descriptor)).orElseThrow(),
                batch -> BuildMappingPersister.persist(fixture.indexes(), batch, 0, snapshot)).join();
        assertThat(result.isFullySuccessful()).isTrue();
        fixture.indexes().publishIndexGeneration(new IndexPublicationRequest(id, id, "a".repeat(64), 0, snapshot,
                IndexType.BLOOM_FILTER.name(), IndexGenerationFormat.currentScalar(),
                1, descriptor.updatedAt(), Instant.now()));
        ScalarHistoricalPublicationFixture.makeHistorical(fixture.database(), id, "unqualified-scalar-writer");
    }

    private IndexingConfig config(boolean automatic) {
        return new IndexingConfig(directory.resolve("indexes").toUri().toString(), false, null,
                new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, automatic, 2), null));
    }

    private IndexConsistencyChecker checker(Fixture fixture, boolean automatic) {
        return checker(fixture, fixture.indexes(), automatic);
    }

    private IndexConsistencyChecker checker(Fixture fixture, IndexMetadataStore store, boolean automatic) {
        return new IndexConsistencyChecker(new IndexConsistencyContext(store, fixture.services(),
                fixture.resolver(), config(automatic), new MaintenanceLeaderElection(
                        new InMemoryDistributedLease(), "decimal-checker")), null);
    }

    private static List<String> selectable(JdbcIndexMetadataStore indexes, String snapshot, String column) {
        return indexes.findPublishedIndexCandidates(TENANT, "cat", "db", "items", snapshot, List.of(column))
                .stream().map(candidate -> candidate.descriptor().indexId()).toList();
    }

    private static QuerySession session() {
        return new QuerySession("decimal-index", Map.of(), new UserIdentity("builder", Set.of(), Map.of(), Instant.EPOCH),
                TENANT, Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static void write(Catalog catalog, long firstId, List<BigDecimal> values) throws Exception {
        var builder = catalog.getTable(SDK_TABLE).newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            for (int i = 0; i < values.size(); i++) {
                BigDecimal value = values.get(i);
                writer.write(GenericRow.of(firstId + i,
                        value == null ? null : Decimal.fromBigDecimal(value, PRECISION, SCALE), 20000 + i));
            }
            commit.commit(writer.prepareCommit());
        }
    }

    private static List<BigDecimal> readAmounts(Catalog catalog) throws Exception {
        var read = catalog.getTable(SDK_TABLE).newReadBuilder();
        List<BigDecimal> amounts = new ArrayList<>();
        try (var rows = read.newRead().createReader(read.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                amounts.add(row.isNullAt(1) ? null : row.getDecimal(1, PRECISION, SCALE).toBigDecimal());
            }
        }
        return amounts;
    }
}
