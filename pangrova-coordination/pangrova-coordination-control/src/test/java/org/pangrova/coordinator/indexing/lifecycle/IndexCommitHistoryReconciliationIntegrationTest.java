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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.api.index.CommitEvent;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DeferredSnapshotPinProvider;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.indexing.api.data.BTreeIndexData;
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

/** Actual PostgreSQL commit heads, Iceberg snapshot history and scalar index artifact coverage. */
class IndexCommitHistoryReconciliationIntegrationTest {
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");
    private static final String INDEX = "history-index";
    private static final String TENANT = "history-tenant";

    @TempDir Path directory;

    @Test
    void delayedExpiredAndAbandonedCommitsCannotPoisonOrRegressCurrentIndex() throws Exception {
        exercise(SharedPostgresContainer.migratedDataSource("index_commit_history"));
    }

    void exercise(DataSource db) throws Exception {
        var indexes = new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
        var claims = new JdbcIndexBuildClaimRepository(db);
        GenerationAuthorityFixtures.provision(db, TENANT, "builder",
                DeferredAuthorizationScope.raw(TABLE, Set.of("id"), TABLE));
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("warehouse").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"), new Schema(
                    Types.NestedField.required(1, "id", Types.IntegerType.get())));
            var a = file(table, "a", 17);
            table.newAppend().appendFile(a).commit();
            String firstAppend = snapshot(table);
            var b = file(table, "b", 23);
            table.newAppend().appendFile(b).commit();
            String secondAppend = snapshot(table);
            table.newDelete().deleteFile(b).commit();
            String deleted = snapshot(table);
            var updated = file(table, "a-updated", 18);
            table.newOverwrite().deleteFile(a).addFile(updated).commit();
            String merged = snapshot(table);
            var c = file(table, "c", 31);
            table.newAppend().appendFile(c).commit();
            String base = snapshot(table);
            seed(db, indexes, claims, updated, base, table.schema());

            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                    definition -> new ConnectorCatalogHandle(definition, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            var resolver = new ConnectorAccessorResolver(registry);
            var config = new IndexingConfig(directory.resolve("indexes").toUri().toString(), false, null,
                    new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, true, 2), null));
            var providers = new IndexEngineRegistry(List.of(new BTreeStrategyProvider()));
            var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(providers.providers()));
            try (var builds = new IndexBuildCoordinator(new IndexBuildContext(config, providers,
                    new IndexStorageManager(), serializer, claims, new MetadataBackedGenerationChecker(indexes),
                    new DeferredSnapshotPinProvider(indexes, null, resolver), null), null)) {
                var services = new IndexBuildServices(builds, null);
                var context = new IndexCommitContext(indexes, services, resolver);
                var initial = indexes.findIndex(INDEX).orElseThrow();
                assertThat(new IndexGenerationRefresher(context, null).refresh(initial, new IndexRefreshInput(base,
                        List.of(info(updated), info(c)), List.of(updated.location()), true))).isFalse();
                try (var ddl = new org.pangrova.coordinator.indexing.ddl.IndexDdlExecutor(
                        new org.pangrova.coordinator.indexing.ddl.IndexDdlContext(indexes, services, registry, resolver),
                        null, null)) {
                    ddl.executeAlterIndex(new org.pangrova.parser.api.ast.statement.AlterIndexStatement(INDEX,
                            org.pangrova.parser.api.ast.Identifier.of("cat", "db", "items")),
                            new org.pangrova.query.api.session.QuerySession("scalar-history-rebuild", Map.of(),
                                    new org.pangrova.security.api.identity.UserIdentity(
                                            "builder", Set.of(), Map.of(), Instant.EPOCH), TENANT, java.util.Optional.empty(),
                                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory()
                                            .capture()));
                }
                verify(indexes, serializer, base, 1, List.of(updated, c), 18, 31);
                try (var handler = new IndexCommitHandler(context, null,
                        new MaintenanceLeaderElection(new InMemoryDistributedLease(), "history-commit"), 16);
                     var checker = new IndexConsistencyChecker(new IndexConsistencyContext(indexes, services, resolver,
                             config, new MaintenanceLeaderElection(
                                     new InMemoryDistributedLease(), "history-consistency")), null)) {
                    var replayed = new ArrayList<String>();
                    handler.registerDurableCommitProcessor(event -> replayed.add(event.snapshotId()));

                    // Earlier destructive commits are already represented by the
                    // later immutable generation. They must not make it STALE.
                    handler.onCommit(event("delayed-delete", deleted, CommitEventType.DELETE, List.of(), List.of(b)));
                    handler.onCommit(event("delayed-merge", merged, CommitEventType.MERGE,
                            List.of(updated), List.of(a)));
                    poll(handler, replayed, List.of(deleted, merged));
                    verify(indexes, serializer, base, 1, List.of(updated, c), 18, 31);

                    // Expire only unpinned historical metadata, not source bytes.
                    table.expireSnapshots().expireSnapshotId(Long.parseLong(firstAppend))
                            .expireSnapshotId(Long.parseLong(secondAppend)).cleanExpiredFiles(false).commit();
                    table.refresh();
                    assertThat(table.snapshot(Long.parseLong(firstAppend))).isNull();
                    assertThat(table.snapshot(Long.parseLong(secondAppend))).isNull();
                    handler.onCommit(event("expired-current", firstAppend, CommitEventType.APPEND,
                            List.of(a), List.of()));
                    handler.onCommit(event("already-covered", base, CommitEventType.APPEND, List.of(c), List.of()));
                    poll(handler, replayed, List.of(firstAppend, base));
                    verify(indexes, serializer, base, 1, List.of(updated, c), 18, 31);

                    // A different expired append is the durable queue head while
                    // the table advances. Recovery must use the complete retained
                    // current inventory and acknowledge the head before its successor.
                    var d = file(table, "d", 41);
                    table.newAppend().appendFile(d).commit();
                    String advanced = snapshot(table);
                    Map<String, String> oldPaths = physicalPaths(indexes, 1);
                    handler.onCommit(event("expired-drift", secondAppend, CommitEventType.APPEND,
                            List.of(b), List.of()));
                    handler.onCommit(event("current-after-expired", advanced, CommitEventType.APPEND,
                            List.of(d), List.of()));
                    poll(handler, replayed, List.of(secondAppend, advanced));
                    verify(indexes, serializer, advanced, 2, List.of(updated, c, d), 18, 31, 41);
                    // Full replacement must not copy historical artifact paths.
                    assertThat(physicalPaths(indexes, 2).get(updated.location()))
                            .isNotEqualTo(oldPaths.get(updated.location()));
                    assertThat(physicalPaths(indexes, 2).get(c.location()))
                            .isNotEqualTo(oldPaths.get(c.location()));

                    table.newDelete().deleteFile(d).commit();
                    String deleteCurrent = snapshot(table);
                    handler.onCommit(event("actual-current-delete", deleteCurrent, CommitEventType.DELETE,
                            List.of(), List.of(d)));
                    poll(handler, replayed, List.of(deleteCurrent));
                    assertThat(indexes.findIndex(INDEX).orElseThrow().state()).isEqualTo(IndexState.STALE);
                    checker.checkAll();
                    verify(indexes, serializer, deleteCurrent, 3, List.of(updated, c), 18, 31);
                    // Direct at-least-once replay after publication uses the
                    // existing idempotent generation decision, not a new build.
                    handler.processTableCommit(new IndexCommitHandler.MergedCommitFiles(TENANT, "cat", "db",
                            "items", List.of(), List.of(d.location()), CommitEventType.DELETE, deleteCurrent, null));
                    assertThat(replayed).containsExactly(deleteCurrent);
                    replayed.clear();
                    verify(indexes, serializer, deleteCurrent, 3, List.of(updated, c), 18, 31);

                    // A retained descendant can belong to an abandoned branch.
                    // Roll back to the covered base; the late event cannot
                    // manufacture a generation at the abandoned branch.
                    var e = file(table, "abandoned", 51);
                    table.newAppend().appendFile(e).commit();
                    String abandoned = snapshot(table);
                    table.manageSnapshots().rollbackTo(Long.parseLong(deleteCurrent)).commit();
                    handler.onCommit(event("abandoned-covered", abandoned, CommitEventType.APPEND,
                            List.of(e), List.of()));
                    poll(handler, replayed, List.of(abandoned));
                    verify(indexes, serializer, deleteCurrent, 3, List.of(updated, c), 18, 31);

                    // A separate abandoned descendant is still retained, but
                    // another branch is now current. Its event is forward from
                    // the base, not causal to the authoritative actual table.
                    var e2 = file(table, "abandoned-second", 52);
                    table.newAppend().appendFile(e2).commit();
                    String secondAbandoned = snapshot(table);
                    table.manageSnapshots().rollbackTo(Long.parseLong(deleteCurrent)).commit();
                    var f = file(table, "current-branch", 61);
                    table.newAppend().appendFile(f).commit();
                    String branchCurrent = snapshot(table);
                    handler.onCommit(event("abandoned-drift", secondAbandoned, CommitEventType.APPEND,
                            List.of(e2), List.of()));
                    handler.onCommit(event("real-branch-current", branchCurrent, CommitEventType.APPEND,
                            List.of(f), List.of()));
                    poll(handler, replayed, List.of(secondAbandoned, branchCurrent));
                    verify(indexes, serializer, branchCurrent, 4, List.of(updated, c, f), 18, 31, 61);

                    // Preserve useful incremental maintenance for a retained
                    // causal event even if the actual current snapshot advanced.
                    var priorPaths = physicalPaths(indexes, 4);
                    var g = file(table, "causal", 71);
                    table.newAppend().appendFile(g).commit();
                    String causal = snapshot(table);
                    var h = file(table, "next", 81);
                    table.newAppend().appendFile(h).commit();
                    String next = snapshot(table);
                    handler.onCommit(event("causal-retained", causal, CommitEventType.APPEND,
                            List.of(g), List.of()));
                    handler.onCommit(event("causal-current", next, CommitEventType.APPEND,
                            List.of(h), List.of()));
                    poll(handler, replayed, List.of(causal, next));
                    verify(indexes, serializer, next, 6, List.of(updated, c, f, g, h), 18, 31, 61, 71, 81);
                    assertThat(physicalPaths(indexes, 5)).containsAllEntriesOf(priorPaths);
                    assertThat(physicalPaths(indexes, 6)).containsAllEntriesOf(priorPaths);
                }
            } finally {
                registry.shutdown();
            }
        }
    }

    private static void poll(IndexCommitHandler handler, List<String> replayed, List<String> expected) {
        for (int i = 0; i <= expected.size(); i++) handler.pollCommitLogOnce();
        assertThat(replayed).containsExactlyElementsOf(expected);
        replayed.clear();
    }

    private static CommitEvent event(String id, String snapshot, CommitEventType type,
                                     List<DataFile> added, List<DataFile> removed) {
        return new CommitEvent(TENANT, "cat", "db", "items",
                added.stream().map(DataFile::location).toList(), removed.stream().map(DataFile::location).toList(),
                Instant.now(), snapshot, type, Sha256Digests.sha256Hex(id));
    }

    private static String snapshot(Table table) {
        table.refresh();
        return Long.toString(table.currentSnapshot().snapshotId());
    }

    private static DataFileInfo info(DataFile file) {
        return new DataFileInfo(file.location(), file.recordCount(), file.fileSizeInBytes(), "parquet");
    }

    private static DataFile file(Table table, String name, int id) throws Exception {
        var path = table.location() + "/data/" + name + ".parquet";
        var row = GenericRecord.create(table.schema());
        row.setField("id", id);
        try (var writer = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).build()) {
            writer.add(row);
        }
        return DataFiles.builder(table.spec()).withPath(path).withFormat("parquet").withRecordCount(1)
                .withFileSizeInBytes(table.io().newInputFile(path).getLength()).build();
    }

    private static void seed(DataSource db, JdbcIndexMetadataStore indexes,
                             JdbcIndexBuildClaimRepository claims,
                             DataFile data, String snapshot, Schema schema) {
        Instant created = Instant.parse("2026-01-01T00:00:00Z");
        var descriptor = new IndexDescriptor(INDEX, INDEX, "cat", "db", "items", List.of("id"),
                IndexType.BTREE, Map.of(), IndexState.BUILDING, null, 0, snapshot, null, created, created, TENANT)
                .withSourceSchemaFingerprint(org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint.of(
                        List.of("id"), org.pangrova.connector.iceberg.type.IcebergTypeMapper.toPangrovaColumns(schema)));
        indexes.registerIndexWithBuildAuthority(descriptor, "builder");
        assertThat(claims.tryClaim(INDEX, 0, "legacy-writer", Instant.now())).isTrue();
        indexes.registerIndexFile("legacy-writer", new IndexFileMapping(INDEX, data.location(), "legacy:" + INDEX,
                data.recordCount(), 1, "a".repeat(64), 0, snapshot, 0, created, 0));
        indexes.publishIndexGeneration(new IndexPublicationRequest(INDEX, INDEX, "a".repeat(64), 0,
                snapshot, "BTREE", IndexGenerationFormat.currentScalar(), 1, created, created.plusSeconds(1)));
        ScalarHistoricalPublicationFixture.makeHistorical(db, INDEX, "unqualified-scalar-writer");
    }

    private static Map<String, String> physicalPaths(JdbcIndexMetadataStore indexes, int generation) {
        return indexes.getIndexFileMappings(INDEX).stream().filter(mapping -> mapping.generation() == generation)
                .collect(java.util.stream.Collectors.toUnmodifiableMap(
                        IndexFileMapping::dataFilePath, IndexFileMapping::indexFilePath));
    }

    private static void verify(JdbcIndexMetadataStore indexes, IndexSerializer serializer, String snapshot,
                               int generation, List<DataFile> files, Integer... expected) throws Exception {
        var descriptor = indexes.findIndex(INDEX).orElseThrow();
        assertThat(descriptor.state()).isEqualTo(IndexState.READY);
        assertThat(descriptor.generation()).isEqualTo(generation);
        var active = indexes.findActiveIndexGeneration(INDEX).orElseThrow();
        assertThat(active.sourceSnapshot()).isEqualTo(snapshot);
        assertThat(active.generation()).isEqualTo(generation);
        var mappings = indexes.getIndexFileMappings(INDEX).stream()
                .filter(mapping -> mapping.generation() == generation).toList();
        assertThat(mappings).extracting(IndexFileMapping::dataFilePath)
                .containsExactlyInAnyOrderElementsOf(files.stream().map(DataFile::location).toList());
        var keys = new ArrayList<Comparable<?>>();
        for (var mapping : mappings) {
            var bytes = Files.readAllBytes(Path.of(URI.create(mapping.indexFilePath())));
            assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(mapping.checksum());
            var data = (BTreeIndexData) serializer.deserialize(bytes).orElseThrow();
            for (var page : data.leafPages()) keys.addAll(page.keys());
        }
        assertThat(keys).containsExactlyInAnyOrder(expected);
    }
}
