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
import org.pangrova.indexing.api.data.BTreeIndexData;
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
            seedLegacy(indexes, claims, INDEX, COLUMNS, source, snapshot);
            seedLegacy(indexes, claims, "single", List.of("id"), source, snapshot);
            assertThat(selectable(indexes)).containsExactly("single");

            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            var resolver = new ConnectorAccessorResolver(registry);
            var config = new IndexingConfig(directory.resolve("indexes").toUri().toString(), false, null,
                    new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, automatic, 2), null));
            var providers = new IndexEngineRegistry(List.of(new BTreeStrategyProvider()));
            var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(providers.providers()));
            try (var builds = new IndexBuildCoordinator(new IndexBuildContext(config, providers, new IndexStorageManager(),
                    serializer, claims, new MetadataBackedGenerationChecker(indexes),
                    new DeferredSnapshotPinProvider(indexes, null, resolver), null), null)) {
                var services = new IndexBuildServices(builds, null);
                try (var checker = new IndexConsistencyChecker(new IndexConsistencyContext(indexes, services, resolver,
                        config, new MaintenanceLeaderElection(new InMemoryDistributedLease(), "test")), null)) {
                    checker.checkAll();
                    if (!automatic) {
                        var stale = indexes.findIndex(INDEX).orElseThrow();
                        assertThat(stale.state()).isEqualTo(IndexState.STALE);
                        assertThat(stale.staleReason()).isEqualTo("declared_projection_required");
                        assertThat(selectable(indexes)).containsExactly("single");
                        var refresh = new IndexGenerationRefresher(new IndexCommitContext(indexes, services, resolver), null);
                        assertThat(refresh.refresh(stale, new IndexRefreshInput(snapshot,
                                List.of(new DataFileInfo(source.location(), source.recordCount(),
                                        source.fileSizeInBytes(), "parquet")), List.of(source.location()), true))).isTrue();
                    }
                    verify(indexes, serializer, table, 1, List.of(oldA, b));
                    assertThat(selectable(indexes)).containsExactlyInAnyOrder("single", INDEX);
                    assertThat(indexes.getIndexFileMappings(INDEX)).extracting(IndexFileMapping::generation)
                            .containsExactlyInAnyOrder(0, 1);
                    assertThat(indexes.findIndex("single").orElseThrow().generation()).isZero();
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
                        table.newAppend().appendFile(file(table, "reinsert-b", List.of(b))).commit();
                        checker.checkAll();
                        checker.checkAll();
                        verify(indexes, serializer, table, 5, List.of(updated, b));
                    }
                }
            } finally {
                registry.shutdown();
            }
        }
    }

    private record Item(int id, String category, int amount) {
        CompositeIndexKey key() { return new CompositeIndexKey(List.of(category, amount, id)); }
    }

    private static List<String> selectable(JdbcIndexMetadataStore indexes) {
        return indexes.findReadyIndexesForColumns(TENANT, "cat", "db", "items", List.of("id"), true)
                .stream().map(IndexDescriptor::indexId).toList();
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
        assertThat(active.format().writerBuildId()).isEqualTo(IndexGenerationFormat.ORDERED_SCALAR_WRITER);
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

    private static void seedLegacy(JdbcIndexMetadataStore indexes, JdbcIndexBuildClaimRepository claims,
                                   String id, List<String> columns, DataFile data, String snapshot) {
        Instant created = Instant.parse("2026-01-01T00:00:00Z");
        var desc = new IndexDescriptor(id, id, "cat", "db", "items", columns, IndexType.BTREE, Map.of(),
                IndexState.BUILDING, null, 0, snapshot, null, created, created, TENANT);
        indexes.registerIndexWithBuildAuthority(desc, "builder");
        assertThat(claims.tryClaim(id, 0, "old-writer", Instant.now())).isTrue();
        indexes.registerIndexFile("old-writer", new IndexFileMapping(id, data.location(), "old:" + id,
                data.recordCount(), 1, "a".repeat(64), 0, snapshot, 0, created, 0));
        indexes.publishIndexGeneration(new IndexPublicationRequest(id, id, 0, snapshot, "BTREE",
                new IndexGenerationFormat("pangrova.index-file", 1, 0, IndexSerializer.ARTIFACT_FORMAT_SCHEMA_SHA256,
                        IndexSerializer.WRITER_BUILD_ID), 1, created, created.plusSeconds(1)));
    }
}
