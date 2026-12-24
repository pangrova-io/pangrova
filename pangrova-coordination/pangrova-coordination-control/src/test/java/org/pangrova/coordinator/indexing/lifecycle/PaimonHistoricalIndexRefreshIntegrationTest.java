package org.pangrova.coordinator.indexing.lifecycle;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.api.index.CommitEvent;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.SnapshotFileDelta;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.paimon.PaimonConnectorFactory;
import org.pangrova.connector.paimon.index.PaimonSnapshotAwareMetadata;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DeferredSnapshotPinProvider;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.IndexDdlContext;
import org.pangrova.coordinator.indexing.ddl.IndexDdlExecutor;
import org.pangrova.indexing.api.data.btree.BTreeIndexData;
import org.pangrova.indexing.api.data.CompositeIndexKey;
import org.pangrova.indexing.api.enums.IndexState;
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
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.parser.api.ast.statement.CreateIndexStatement;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Real durable commit-log replay through physical Paimon append-only compaction. */
class PaimonHistoricalIndexRefreshIntegrationTest {

    private static final String TENANT = "paimon-history";
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");
    private static final Identifier SDK_TABLE = Identifier.create("db", "items");
    private static final List<String> COLUMNS = List.of("payload", "id");

    @TempDir
    Path directory;

    @Test
    void delayedAppendBuildsRetainedSnapshotBeforeCompactionReplacement() throws Exception {
        exercise(SharedPostgresContainer.migratedDataSource("paimon_index_history"));
    }

    void exercise(DataSource dataSource) throws Exception {
        String warehouse = directory.resolve("warehouse").toUri().toString();
        var options = new Options();
        options.setString("warehouse", warehouse);
        var indexes = new JdbcIndexMetadataStore(dataSource, TableWriteAuthorityFixture.create()::requireCurrent);
        GenerationAuthorityFixtures.provision(dataSource, TENANT, "builder",
                DeferredAuthorizationScope.raw(TABLE, Set.copyOf(COLUMNS), TABLE));
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(SDK_TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("payload", DataTypes.STRING()).option("bucket", "1").option("bucket-key", "id")
                    .option(CoreOptions.WRITE_ONLY.key(), "false")
                    .option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "16")
                    .option(CoreOptions.COMPACTION_FORCE_REWRITE_ALL_FILES.key(), "true").build(), false);
            write(catalog, 17, "first");
            var metadata = new PaimonSnapshotAwareMetadata(catalog.getTable(SDK_TABLE));
            String initial = metadata.currentSnapshotId().orElseThrow();
            var connector = new PaimonConnectorFactory().create("cat", Map.of(
                    "warehouse", warehouse, "temp-dir", directory.resolve("spill").toString()), Optional::empty);
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(dataSource),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "paimon", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            var resolver = new ConnectorAccessorResolver(registry);
            var config = new IndexingConfig(directory.resolve("indexes").toUri().toString(), false, null,
                    new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, true, 2), null));
            var providers = new IndexEngineRegistry(List.of(new BTreeStrategyProvider()));
            var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(providers.providers()), true);
            try (var builds = new IndexBuildCoordinator(new IndexBuildContext(config, providers,
                    new IndexStorageManager(), serializer, new JdbcIndexBuildClaimRepository(dataSource),
                    new MetadataBackedGenerationChecker(indexes),
                    new DeferredSnapshotPinProvider(indexes, null, resolver), null), null)) {
                var services = new IndexBuildServices(builds, null);
                try (var ddl = new IndexDdlExecutor(new IndexDdlContext(indexes, services, registry, resolver), null)) {
                    ddl.executeCreateIndex(new CreateIndexStatement("idx",
                            org.pangrova.parser.api.ast.Identifier.of("cat", "db", "items"),
                            COLUMNS, "BTREE", false, Map.of(), true), session());
                }
                String indexId = indexes.findIndexesByTable(TENANT, "cat", "db", "items")
                        .get(0).indexId();
                verify(indexes, serializer, indexId, initial, 0, key("first", 17));
                write(catalog, 23, "second");
                String appended = metadata.currentSnapshotId().orElseThrow();
                var append = metadata.diffFiles(initial, appended);
                assertThat(append.added()).hasSize(1);
                connector.getMetadata(null).executeProcedure(null, "compact", Map.of("arg0", "db.items"));
                String compacted = metadata.currentSnapshotId().orElseThrow();
                assertThat(compacted).isNotEqualTo(appended);
                var compact = metadata.diffFiles(appended, compacted);
                assertThat(compact.removed()).contains(append.added().get(0).path());

                var replayed = new ArrayList<String>();
                try (var handler = new IndexCommitHandler(new IndexCommitContext(indexes, services, resolver), null,
                        new MaintenanceLeaderElection(new InMemoryDistributedLease(), "paimon-history"), 16)) {
                    handler.registerDurableCommitProcessor(event -> replayed.add(event.snapshotId()));
                    handler.onCommit(event(appended, CommitEventType.APPEND, append));
                    handler.pollCommitLogOnce();
                    assertThat(replayed).containsExactly(appended);
                    verify(indexes, serializer, indexId, appended, 1, key("first", 17), key("second", 23));
                    handler.onCommit(event(compacted, CommitEventType.COMPACT, compact));
                    handler.pollCommitLogOnce();
                    handler.pollCommitLogOnce();
                    assertThat(replayed).containsExactly(appended, compacted);
                    verify(indexes, serializer, indexId, compacted, 2, key("first", 17), key("second", 23));
                    assertThat(indexes.getIndexFileMappings(indexId).stream().map(IndexFileMapping::generation))
                            .contains(0, 1, 2);
                }
                // Ordinary Paimon scalar acquisition/read/refresh still works.
                // Its current SDK does not qualify incarnation-atomic tag release.
                var candidates = indexes.listScalarSnapshotPinCleanupCandidates(Instant.now(), 100).stream()
                        .filter(pin -> pin.owner().indexId().equals(indexId)).toList();
                assertThat(candidates).hasSize(3);
                assertThat(candidates).allMatch(pin -> pin.physicalOwner().isPresent());
                var deferred = new DeferredSnapshotPinProvider(indexes, null, resolver);
                assertThat(deferred.cleanupDrainedScalarPins(() -> true)).isZero();
                var scoped = org.pangrova.coordinator.query.session.SessionContextConverter
                        .toConnectorSession(session(), "cat", "db");
                var actualPins = connector.getMetadata(scoped).getScopedIndexSupport(scoped).orElseThrow()
                        .getSnapshotPinProvider().orElseThrow().getSnapshotPinsForIndex("cat", "db", "items", indexId);
                for (var candidate : candidates) {
                    assertThat(indexes.findScalarSnapshotPin(candidate.owner()).orElseThrow().state())
                            .isEqualTo("RELEASING");
                    assertThat(actualPins).anyMatch(pin -> pin.owner().equals(candidate.owner())
                            && pin.snapshotToken().equals(candidate.snapshot()));
                }
                verify(indexes, serializer, indexId, compacted, 2, key("first", 17), key("second", 23));
            } finally {
                registry.shutdown();
            }
        }
    }

    private static QuerySession session() {
        return new QuerySession("paimon-index", Map.of(), new UserIdentity("builder", Set.of(), Map.of(), Instant.EPOCH),
                TENANT, Optional.empty(), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private static CommitEvent event(String snapshot, CommitEventType type, SnapshotFileDelta delta) {
        return new CommitEvent(TENANT, "cat", "db", "items",
                delta.added().stream().map(SnapshotDataFile::path).toList(), delta.removed(),
                Instant.now(), snapshot, type, Sha256Digests.sha256Hex(type + ":" + snapshot));
    }

    private static CompositeIndexKey key(String payload, long id) {
        return new CompositeIndexKey(List.of(payload, id));
    }

    private static void verify(JdbcIndexMetadataStore indexes, IndexSerializer serializer, String indexId,
                               String snapshot, int generation, CompositeIndexKey... expected) throws Exception {
        var descriptor = indexes.findIndex(indexId).orElseThrow();
        assertThat(descriptor.state()).isEqualTo(IndexState.READY);
        assertThat(descriptor.generation()).isEqualTo(generation);
        assertThat(indexes.findActiveIndexGeneration(indexId)).hasValueSatisfying(active -> {
            assertThat(active.generation()).isEqualTo(generation);
            assertThat(active.sourceSnapshot()).isEqualTo(snapshot);
            assertThat(active.format().writerBuildId()).isEqualTo(IndexGenerationFormat.EXACT_SCALAR_SOURCE_OWNER_WRITER);
        });
        var keys = new ArrayList<Comparable<?>>();
        for (var mapping : indexes.getIndexFileMappings(indexId)) {
            if (mapping.generation() != generation) continue;
            byte[] bytes = Files.readAllBytes(Path.of(URI.create(mapping.indexFilePath())));
            assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(mapping.checksum());
            var artifact = (BTreeIndexData) serializer.deserialize(bytes).orElseThrow();
            for (var leaf : artifact.leafPages()) keys.addAll(leaf.keys());
        }
        assertThat(keys).containsExactlyInAnyOrder(expected);
    }

    private static void write(Catalog catalog, long id, String payload) throws Exception {
        var builder = catalog.getTable(SDK_TABLE).newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(GenericRow.of(id, BinaryString.fromString(payload)));
            commit.commit(writer.prepareCommit());
        }
    }
}
