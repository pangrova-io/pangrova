package org.pangrova.coordinator.indexing.lifecycle;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DeferredSnapshotPinProvider;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.indexing.api.data.btree.BTreeIndexData;
import org.pangrova.indexing.api.data.CompositeIndexKey;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.build.DataFileInfo;
import org.pangrova.indexing.build.IndexBuildContext;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.config.ConsistencyConfig;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.config.LifecycleConfig;
import org.pangrova.indexing.storage.IndexStorageManager;
import org.pangrova.indexing.strategies.btree.provider.BTreeStrategyProvider;
import org.pangrova.indexing.strategy.IndexEngineRegistry;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.metadata.testinfra.GenerationAuthorityFixtures;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

class CompositeIndexProjectionUpgradeIntegrationTest {
    private static final List<String> COLUMNS = List.of("category", "amount", "id");
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");
    private static final String INDEX = "composite";
    private static final String TENANT = "projection-tenant";

    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void onlyExactRebuiltKeysAreSelectable(boolean automatic) throws Exception {
        exercise(SharedPostgresContainer.migratedDataSource("projection_upgrade"), automatic);
    }

    void exercise(DataSource db, boolean automatic) throws Exception {
        var indexes = new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
        var claims = new JdbcIndexBuildClaimRepository(db);
        GenerationAuthorityFixtures.provision(db, TENANT, "builder",
                DeferredAuthorizationScope.raw(TABLE, Set.copyOf(COLUMNS), TABLE));
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("wh").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"), new Schema(
                    Types.NestedField.required(1, "id", Types.IntegerType.get()),
                    Types.NestedField.required(2, "category", Types.StringType.get()),
                    Types.NestedField.required(3, "amount", Types.IntegerType.get())));
            var oldA = new Item(17, "x", 4);
            var b = new Item(23, "x", 8);
            var source = file(table, "initial", List.of(oldA, b));
            table.newAppend().appendFile(source).commit();
            var snapshot = Long.toString(table.currentSnapshot().snapshotId());
            seedLegacy(db, indexes, claims, INDEX, COLUMNS, source, snapshot, table.schema());
            seedLegacy(db, indexes, claims, "single", List.of("id"), source, snapshot, table.schema());
            assertThat(selectable(indexes, snapshot)).isEmpty();

            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            var resolver = new ConnectorAccessorResolver(registry);
            var config = new IndexingConfig(directory.resolve("indexes").toUri().toString(), false, null,
                    new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, automatic, 2), null));
            var providers = new IndexEngineRegistry(List.of(new BTreeStrategyProvider()));
            var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(providers.providers()), true);
            try (var builds = new IndexBuildCoordinator(new IndexBuildContext(config, providers, new IndexStorageManager(),
                    serializer, claims, new MetadataBackedGenerationChecker(indexes),
                    new DeferredSnapshotPinProvider(indexes, null, resolver), null), null)) {
                var services = new IndexBuildServices(builds, null);
                try (var checker = new IndexConsistencyChecker(new IndexConsistencyContext(indexes, services, resolver,
                        config, new MaintenanceLeaderElection(new InMemoryDistributedLease(), "test")), null)) {
                    checker.checkAll();
                    assertThat(selectable(indexes, snapshot)).isEmpty();
                    for (String id : List.of(INDEX, "single")) {
                        var stale = indexes.findIndex(id).orElseThrow();
                        assertThat(stale.state()).isEqualTo(IndexState.STALE);
                        assertThat(stale.staleReason()).isEqualTo(
                                org.pangrova.indexing.api.evolution.IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
                        assertThat(indexes.findIndexGenerationSnapshotReservation(id, 1, snapshot)).isEmpty();
                        rebuild(indexes, services, registry, resolver, id);
                    }
                    verify(indexes, serializer, table, 1, List.of(oldA, b));
                    assertThat(selectable(indexes, snapshot)).containsExactlyInAnyOrder("single", INDEX);
                    assertThat(indexes.getIndexFileMappings(INDEX)).extracting(IndexFileMapping::generation)
                            .containsExactlyInAnyOrder(0, 1);
                    assertThat(indexes.findIndex("single").orElseThrow().generation()).isOne();
                    assertThat(indexes.getIndexFileMappings("single")).extracting(IndexFileMapping::generation)
                            .containsExactlyInAnyOrder(0, 1);
                    assertThat(indexes.findActiveIndexGeneration("single").orElseThrow().sourceId())
                            .isNotEqualTo("single");
                    assertThat(indexes.findActiveIndexGeneration("single").orElseThrow().format().writerBuildId())
                            .isEqualTo(IndexGenerationFormat.EXACT_SCALAR_SOURCE_OWNER_WRITER);
                    var single = indexes.getIndexFileMappings("single").stream()
                            .filter(mapping -> mapping.generation() == 1).findFirst().orElseThrow();
                    assertThat(single.indexFilePath()).isNotEqualTo("old:single");
                    var singleData = (BTreeIndexData) serializer.deserialize(
                            Files.readAllBytes(Path.of(URI.create(single.indexFilePath())))).orElseThrow();
                    assertThat(singleData.leafPages().stream().flatMap(page -> page.keys().stream()))
                            .containsExactly(17, 23);
                    if (automatic) {
                        var updated = new Item(17, "y", 5);
                        var changed = file(table, "cow", List.of(updated, b));
                        table.newOverwrite().deleteFile(source).addFile(changed).commit();
                        checker.checkAll();
                        verify(indexes, serializer, table, 2, List.of(updated, b));
                        var deleted = file(table, "delete-b", List.of(updated));
                        table.newOverwrite().deleteFile(changed).addFile(deleted).commit();
                        checker.checkAll();
                        verify(indexes, serializer, table, 3, List.of(updated));
                        var compacted = file(table, "compact", List.of(updated));
                        table.newRewrite().rewriteFiles(Set.of(deleted), Set.of(compacted)).commit();
                        checker.checkAll();
                        verify(indexes, serializer, table, 4, List.of(updated));
                        var priorMapping = indexes.getIndexFileMappings(INDEX).stream()
                                .filter(mapping -> mapping.generation() == 4).findFirst().orElseThrow();
                        table.newAppend().appendFile(file(table, "reinsert-b", List.of(b))).commit();
                        checker.checkAll();
                        checker.checkAll();
                        verify(indexes, serializer, table, 5, List.of(updated, b));
                        assertThat(indexes.getIndexFileMappings(INDEX).stream()
                                .filter(mapping -> mapping.generation() == 5
                                        && mapping.dataFilePath().equals(priorMapping.dataFilePath())))
                                .singleElement().satisfies(reused -> {
                                    assertThat(reused.indexFilePath()).isEqualTo(priorMapping.indexFilePath());
                                    assertThat(reused.checksum()).isEqualTo(priorMapping.checksum());
                                });
                    }
                }
            } finally {
                registry.shutdown();
            }
        }
    }

    @org.junit.jupiter.api.Test
    void sameNameSnapshotAndDataPathDoNotAuthorizeAnotherTableIncarnation() throws Exception {
        var db = (org.postgresql.ds.PGSimpleDataSource)
                SharedPostgresContainer.migratedDataSource("scalar_source_incarnation");
        var indexes = new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
        var claims = new JdbcIndexBuildClaimRepository(db);
        GenerationAuthorityFixtures.provision(db, TENANT, "builder",
                DeferredAuthorizationScope.raw(TABLE, Set.copyOf(COLUMNS), TABLE));
        var configuration = new Configuration();
        try (var catalog = new org.apache.iceberg.jdbc.JdbcCatalog(
                ignored -> new HadoopFileIO(configuration), null, true)) {
            catalog.initialize("cat", Map.of("uri", db.getURL(), "jdbc.user", db.getUser(),
                    "jdbc.password", java.util.Objects.toString(db.getPassword(), ""),
                    "warehouse", directory.resolve("jdbc").toUri().toString()));
            catalog.createNamespace(Namespace.of("db"));
            var id = TableIdentifier.of("db", "items");
            var table = catalog.createTable(id, new Schema(
                    Types.NestedField.required(1, "id", Types.IntegerType.get()),
                    Types.NestedField.required(2, "category", Types.StringType.get()),
                    Types.NestedField.required(3, "amount", Types.IntegerType.get())));
            var item = new Item(17, "x", 4);
            var source = file(table, "shared", List.of(item));
            table.newAppend().appendFile(source).commit();
            String snapshot = Long.toString(table.currentSnapshot().snapshotId());
            seedLegacy(db, indexes, claims, INDEX, COLUMNS, source, snapshot, table.schema());
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(configuration), Set.of());
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            var resolver = new ConnectorAccessorResolver(registry);
            var config = new IndexingConfig(directory.resolve("indexes").toUri().toString(), false, null,
                    new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, true, 2), null));
            var providers = new IndexEngineRegistry(List.of(new BTreeStrategyProvider()));
            var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(providers.providers()), true);
            try (var builds = new IndexBuildCoordinator(new IndexBuildContext(config, providers,
                    new IndexStorageManager(), serializer, claims, new MetadataBackedGenerationChecker(indexes),
                    new DeferredSnapshotPinProvider(indexes, null, resolver), null), null);
                    var checker = new IndexConsistencyChecker(new IndexConsistencyContext(indexes,
                            new IndexBuildServices(builds, null), resolver, config,
                            new MaintenanceLeaderElection(new InMemoryDistributedLease(), "test")), null)) {
                var services = new IndexBuildServices(builds, null);
                checker.checkAll();
                rebuild(indexes, services, registry, resolver, INDEX);
                verify(indexes, serializer, table, 1, List.of(item));
                var base = indexes.findIndex(INDEX).orElseThrow();
                var accessors = org.pangrova.coordinator.indexing.ddl.IndexSourceAuthority.forDescriptor(
                        indexes, services, resolver, base);
                var original = accessors.selectScalarSource(base);
                var oldPublication = indexes.findActiveIndexGeneration(INDEX).orElseThrow();
                assertThat(oldPublication.sourceId()).isEqualTo(original.sourceIdentity());
                var oldMapping = indexes.getIndexFileMappings(INDEX).stream()
                        .filter(mapping -> mapping.generation() == 1).findFirst().orElseThrow();

                // Real SDK metadata registration can identify the same immutable data inventory
                // under a new physical table UUID. Numeric IDs and paths alone cannot distinguish it.
                var freshMetadata = org.apache.iceberg.TableMetadata.newTableMetadata(
                        table.schema(), table.spec(), table.location(), table.properties());
                var replacementMetadata = org.apache.iceberg.TableMetadata.buildFrom(freshMetadata)
                        .setBranchSnapshot(table.currentSnapshot(), "main").build();
                assertThat(replacementMetadata.uuid())
                        .isNotEqualTo(original.schemaIdentity().orElseThrow().tableIdentity().formatTableUuid());
                String metadataPath = table.location() + "/metadata/new-owner.metadata.json";
                org.apache.iceberg.TableMetadataParser.write(
                        replacementMetadata, table.io().newOutputFile(metadataPath));
                assertThat(catalog.dropTable(id, false)).isTrue();
                var replacement = catalog.registerTable(id, metadataPath);
                assertThat(Long.toString(replacement.currentSnapshot().snapshotId())).isEqualTo(snapshot);
                var current = accessors.selectScalarSource(base);
                assertThat(current.sourceIdentity()).isNotEqualTo(original.sourceIdentity());
                assertThat(accessors.selectedScalarFiles("cat", current)).containsExactly(
                        new DataFileInfo(source.location(), source.recordCount(), source.fileSizeInBytes(),
                                source.format().name().toLowerCase(java.util.Locale.ROOT)));

                var sourceDescriptor = new org.pangrova.planner.analysis.SplitSourceDescriptor(org.pangrova.planner.metadata.catalog.PlanningRelationAuthority.physical(new org.pangrova.connector.api.metadata.table.QualifiedTableName("cat", "db", "items")), org.pangrova.connector.api.metadata.Constraint.EMPTY, COLUMNS, java.util.Optional.of(current));
                var fetcher = new org.pangrova.coordinator.indexing.IndexAwareSplitFetcher(registry, null, indexes, new org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator());
                assertThat(fetcher.lookupIndexesForQuery(TENANT, TABLE.toString(), "id",
                        List.of(sourceDescriptor), Map.of())).isEmpty();
                var wrong = new org.pangrova.persistence.indexing.api.metadata.IndexFileSelection(
                        base.generation(), snapshot, current.sourceIdentity(), base.indexType());
                assertThat(indexes.batchGetIndexArtifacts(Map.of(INDEX, wrong), List.of(source.location()))).isEmpty();

                try (var handler = new IndexCommitHandler(new IndexCommitContext(indexes, services, resolver),
                        null, 16)) {
                    var metadata = accessors.resolveSnapshotAwareMetadata("cat", "db", "items");
                    var event = new IndexCommitHandler.MergedCommitFiles(TENANT, "cat", "db", "items",
                            List.of(), List.of(), org.pangrova.connector.api.enums.CommitEventType.APPEND,
                            snapshot, Sha256Digests.sha256Hex("same-snapshot-replay"));
                    assertThat(handler.resolveRefreshInput(indexes, metadata, base, event)).isNull();
                }
                checker.checkAll();
                assertThat(indexes.findIndex(INDEX).orElseThrow().staleReason()).isEqualTo(
                        org.pangrova.indexing.api.evolution.IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
                assertThat(indexes.findActiveIndexGeneration(INDEX)).contains(oldPublication);
                assertThat(indexes.findIndexGenerationSnapshotReservation(INDEX, 2, snapshot)).isEmpty();
                rebuild(indexes, services, registry, resolver, INDEX);
                verify(indexes, serializer, replacement, 2, List.of(item));
                assertThat(indexes.findActiveIndexGeneration(INDEX).orElseThrow().sourceId())
                        .isEqualTo(current.sourceIdentity());
                var newMapping = indexes.getIndexFileMappings(INDEX).stream()
                        .filter(mapping -> mapping.generation() == 2).findFirst().orElseThrow();
                assertThat(newMapping.indexFilePath()).isNotEqualTo(oldMapping.indexFilePath());
                assertThat(indexes.getIndexFileMappings(INDEX)).contains(oldMapping);
                assertThat(fetcher.lookupIndexesForQuery(TENANT, TABLE.toString(), "id",
                        List.of(sourceDescriptor), Map.of())).hasSize(1);
            } finally {
                registry.shutdown();
            }
        }
    }

    private record Item(int id, String category, int amount) {
        CompositeIndexKey key() { return new CompositeIndexKey(List.of(category, amount, id)); }
    }

    private static List<String> selectable(JdbcIndexMetadataStore indexes, String snapshot) {
        return indexes.findPublishedIndexCandidates(TENANT, "cat", "db", "items", snapshot, List.of("id"))
                .stream().map(candidate -> candidate.descriptor().indexId()).toList();
    }

    private static DataFile file(Table table, String name, List<Item> items) throws Exception {
        var path = table.location() + "/data/" + name + ".parquet";
        try (var out = Parquet.write(table.io().newOutputFile(path))
                .schema(table.schema()).createWriterFunc(GenericParquetWriter::create).build()) {
            for (var item : items) {
                var row = GenericRecord.create(table.schema());
                row.setField("id", item.id());
                row.setField("category", item.category());
                row.setField("amount", item.amount());
                out.add(row);
            }
        }
        return DataFiles.builder(table.spec()).withPath(path).withFormat("parquet").withRecordCount(items.size())
                .withFileSizeInBytes(table.io().newInputFile(path).getLength()).build();
    }

    private static void verify(JdbcIndexMetadataStore indexes, IndexSerializer serializer,
                               Table table, int generation, List<Item> expected) throws Exception {
        var active = indexes.findActiveIndexGeneration(INDEX).orElseThrow();
        assertThat(active.sourceSnapshot()).isEqualTo(Long.toString(table.currentSnapshot().snapshotId()));
        assertThat(active.generation()).isEqualTo(generation);
        assertThat(active.format().writerBuildId()).isEqualTo(IndexGenerationFormat.EXACT_SCALAR_SOURCE_OWNER_WRITER);
        var keys = new ArrayList<Comparable<?>>();
        for (var m : indexes.getIndexFileMappings(INDEX)) {
            if (m.generation() != generation) continue;
            byte[] bytes = Files.readAllBytes(Path.of(URI.create(m.indexFilePath())));
            assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(m.checksum());
            var data = (BTreeIndexData) serializer.deserialize(bytes).orElseThrow();
            for (var page : data.leafPages()) keys.addAll(page.keys());
        }
        assertThat(keys).containsExactlyInAnyOrderElementsOf(expected.stream().map(Item::key).toList());
    }

    private static void rebuild(JdbcIndexMetadataStore indexes, IndexBuildServices services,
            CatalogRegistry registry, ConnectorAccessorResolver resolver, String name) {
        try (var ddl = new org.pangrova.coordinator.indexing.ddl.IndexDdlExecutor(
                new org.pangrova.coordinator.indexing.ddl.IndexDdlContext(indexes, services, registry, resolver), null)) {
            ddl.executeAlterIndex(new org.pangrova.parser.api.ast.statement.AlterIndexStatement(name,
                    org.pangrova.parser.api.ast.Identifier.of("cat", "db", "items")),
                    new org.pangrova.query.api.session.QuerySession("scalar-owner-rebuild", Map.of(),
                            new org.pangrova.security.api.identity.UserIdentity(
                                    "builder", Set.of(), Map.of(), Instant.EPOCH), TENANT, java.util.Optional.empty(),
                            new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                            new org.pangrova.query.api.session.QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                            java.util.Map.of(), false, java.util.OptionalLong.empty(),
                            java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()));
        }
    }

    private static void seedLegacy(DataSource db, JdbcIndexMetadataStore indexes,
                                   JdbcIndexBuildClaimRepository claims,
                                   String id, List<String> columns, DataFile data, String snapshot, Schema schema) {
        Instant created = Instant.parse("2026-01-01T00:00:00Z");
        var desc = new IndexDescriptor(id, id, "cat", "db", "items", columns, IndexType.BTREE, Map.of(),
                IndexState.BUILDING, null, 0, snapshot, null, created, created, TENANT)
                .withSourceSchemaFingerprint(org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint.of(
                        columns, org.pangrova.connector.iceberg.type.IcebergTypeMapper.toPangrovaColumns(schema)));
        indexes.registerIndexWithBuildAuthority(desc, "builder");
        assertThat(claims.tryClaim(id, 0, "old-writer", Instant.now())).isTrue();
        indexes.registerIndexFile("old-writer", new IndexFileMapping(id, data.location(), "old:" + id,
                data.recordCount(), 1, "a".repeat(64), 0, snapshot, 0, created, 0));
        indexes.publishIndexGeneration(new IndexPublicationRequest(id, id, "a".repeat(64), 0, snapshot, "BTREE",
                IndexGenerationFormat.currentScalar(), 1, created, created.plusSeconds(1)));
        ScalarHistoricalPublicationFixture.makeHistorical(db, id,
                columns.size() > 1 ? "unqualified-declared-projection" : "unqualified-source-writer");
    }
}
