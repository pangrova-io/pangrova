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
import org.pangrova.coordinator.indexing.ddl.IndexDdlContext;
import org.pangrova.coordinator.indexing.ddl.IndexDdlExecutor;
import org.pangrova.indexing.api.data.btree.BTreeIndexData;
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
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.CreateIndexStatement;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
            var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(providers.providers()), true);
            try (var builds = new IndexBuildCoordinator(new IndexBuildContext(config, providers,
                    new IndexStorageManager(), serializer, claims, new MetadataBackedGenerationChecker(indexes),
                    new DeferredSnapshotPinProvider(indexes, null, resolver), null), null)) {
                var services = new IndexBuildServices(builds, null);
                var context = new IndexCommitContext(indexes, services, resolver);
                var initial = indexes.findIndex(INDEX).orElseThrow();
                assertThat(new IndexGenerationRefresher(context, null).refresh(initial, new IndexRefreshInput(base,
                        List.of(info(updated), info(c)), List.of(updated.location()), true))).isFalse();
                try (var ddl = new org.pangrova.coordinator.indexing.ddl.IndexDdlExecutor(
                        new org.pangrova.coordinator.indexing.ddl.IndexDdlContext(indexes, services, registry, resolver), null)) {
                    ddl.executeAlterIndex(new org.pangrova.parser.api.ast.statement.AlterIndexStatement(INDEX,
                            org.pangrova.parser.api.ast.Identifier.of("cat", "db", "items")),
                            new org.pangrova.query.api.session.QuerySession("scalar-history-rebuild", Map.of(),
                                    new org.pangrova.security.api.identity.UserIdentity(
                                            "builder", Set.of(), Map.of(), Instant.EPOCH), TENANT, java.util.Optional.empty(),
                                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory()
                                            .capture(),
                                    new org.pangrova.query.api.session.QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty()));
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

    @Test
    void deferredIndexDoesNotStarveIndependentRefreshOrAcknowledgeCommitEarly() throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("index_commit_independent_refresh");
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
            String base = snapshot(table);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            var registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                    definition -> new ConnectorCatalogHandle(definition, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            var resolver = new ConnectorAccessorResolver(registry);
            var config = new IndexingConfig(directory.resolve("indexes").toUri().toString(), false, null, null);
            var providers = new IndexEngineRegistry(List.of(new BTreeStrategyProvider()));
            var serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(providers.providers()), true);
            try (var builds = new IndexBuildCoordinator(new IndexBuildContext(config, providers,
                    new IndexStorageManager(), serializer, claims, new MetadataBackedGenerationChecker(indexes),
                    new DeferredSnapshotPinProvider(indexes, null, resolver), null), null)) {
                var services = new IndexBuildServices(builds, null);
                createIndependentIndexes(indexes, services, registry, resolver);
                var observed = orderedIndexes(indexes.findIndexesByTable(TENANT, "cat", "db", "items"));
                assertThat(observed).hasSize(2).allSatisfy(index -> {
                    assertThat(index.state()).isEqualTo(IndexState.READY);
                    assertThat(index.lastIndexedSnapshotId()).isEqualTo(base);
                });
                var first = observed.get(0);
                var second = observed.get(1);
                var b = file(table, "b", 23);
                table.newAppend().appendFile(b).commit();
                String target = snapshot(table);
                verifyIndependentCommit(db, indexes, services, resolver, serializer,
                        new IndependentCommit(first, second, base, target, a, b, table));
            } finally {
                registry.shutdown();
            }
        }
    }

    private record IndependentCommit(IndexDescriptor first, IndexDescriptor second, String base,
            String target, DataFile a, DataFile b, Table table) {}

    private static void createIndependentIndexes(JdbcIndexMetadataStore indexes, IndexBuildServices services,
            CatalogRegistry registry, ConnectorAccessorResolver resolver) {
        var actor = new QuerySession("independent-index-builds", Map.of(),
                new UserIdentity("builder", Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        for (String name : List.of("deferred_first", "ready_second")) {
            // Finish each genuine initial build and its snapshot-pin callback
            // before starting the next. Contention belongs to the later
            // deliberate online reservation, not fixture initialization.
            try (var ddl = new IndexDdlExecutor(new IndexDdlContext(indexes, services, registry, resolver), null)) {
                ddl.executeCreateIndex(new CreateIndexStatement(name, Identifier.of("cat", "db", "items"),
                        List.of("id"), "BTREE", false, Map.of(), true), actor);
            }
        }
    }

    private static void verifyIndependentCommit(DataSource db, JdbcIndexMetadataStore indexes,
            IndexBuildServices services, ConnectorAccessorResolver resolver, IndexSerializer serializer,
            IndependentCommit commit) throws Exception {
        var first = commit.first();
        var second = commit.second();
        var prior = indexes.findActiveIndexGeneration(first.indexId()).orElseThrow();
        var priorPins = originalPinRows(db, first);
        assertThat(priorPins).isNotEmpty();
        var reservedAt = Instant.now().truncatedTo(ChronoUnit.MICROS);
        // Actual concurrent online reservation, still owned by its original
        // build. Event refresh must not replace/steal that reservation.
        assertThat(indexes.beginIndexGeneration(first.indexId(), first.generation() + 1,
                commit.target(), reservedAt, first.updatedAt(), first.state(), first.generation())).isTrue();
        var ordered = orderedStore(indexes);
        var context = new IndexCommitContext(ordered, services, resolver);
        try (var handler = new IndexCommitHandler(context, null,
                new MaintenanceLeaderElection(new InMemoryDistributedLease(), "independent-index-commit"), 16)) {
            handler.stopPolling();
            var replayed = new ArrayList<String>();
            handler.registerDurableCommitProcessor(event -> replayed.add(event.snapshotId()));
            var event = event("independent-append", commit.target(), CommitEventType.APPEND,
                    List.of(commit.b()), List.of());
            handler.onCommit(event);
            handler.pollCommitLogOnce();
            assertThat(replayed).isEmpty();
            assertThat(commitProcessed(db, event)).isFalse();
            verifyGeneration(indexes, serializer, first.indexId(), commit.base(), first.generation(),
                    List.of(commit.a()), 17);
            assertThat(indexes.findActiveIndexGeneration(first.indexId())).contains(prior);
            assertThat(originalPinRows(db, first)).containsExactlyElementsOf(priorPins);
            assertThat(indexes.findIndexGenerationSnapshotReservation(first.indexId(), first.generation() + 1,
                    commit.target())).contains(reservedAt);
            verifyGeneration(indexes, serializer, second.indexId(), commit.target(), second.generation() + 1,
                    List.of(commit.a(), commit.b()), 17, 23);
            var independent = indexes.findActiveIndexGeneration(second.indexId()).orElseThrow();

            // A later real append must remain behind the pending head.
            // Replaying the head cannot duplicate the independent generation.
            var c = file(commit.table(), "c", 31);
            commit.table().newAppend().appendFile(c).commit();
            String next = snapshot(commit.table());
            var later = event("independent-later", next, CommitEventType.APPEND, List.of(c), List.of());
            handler.onCommit(later);
            handler.pollCommitLogOnce();
            assertThat(replayed).isEmpty();
            assertThat(commitProcessed(db, event)).isFalse();
            assertThat(commitProcessed(db, later)).isFalse();
            assertThat(indexes.findActiveIndexGeneration(second.indexId())).contains(independent);

            // The competing owner closes its exact reservation. Only then
            // may the pending event rebuild that index and acknowledge.
            assertThat(indexes.failIndexGeneration(first.indexId(), first.generation() + 1, reservedAt,
                    Instant.now().truncatedTo(ChronoUnit.MICROS), "competing build stopped")).isTrue();
            // A poll can legally drain both events in one batch once the
            // head succeeds. Check each intermediate state at the actual
            // downstream callback, immediately before its durable ACK.
            handler.registerDurableCommitProcessor(replay -> observeCausalPublication(
                    db, indexes, serializer, commit, event, later, independent, replay));
            handler.pollCommitLogOnce();
            assertThat(commitProcessed(db, event)).isTrue();
            handler.pollCommitLogOnce();
            for (var index : List.of(first, second)) {
                verifyGeneration(indexes, serializer, index.indexId(), next, index.generation() + 2,
                        List.of(commit.a(), commit.b(), c), 17, 23, 31);
            }
            assertThat(commitProcessed(db, later)).isTrue();
            handler.pollCommitLogOnce();
            assertThat(replayed).containsExactly(commit.target(), next);
        }
    }

    private static void observeCausalPublication(DataSource db, JdbcIndexMetadataStore indexes,
            IndexSerializer serializer, IndependentCommit commit, CommitEvent head, CommitEvent later,
            org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest independent, CommitEvent replay) {
        try {
            if (replay.snapshotId().equals(head.snapshotId())) {
                verifyGeneration(indexes, serializer, commit.first().indexId(), commit.target(),
                        commit.first().generation() + 1, List.of(commit.a(), commit.b()), 17, 23);
                assertThat(indexes.findActiveIndexGeneration(commit.second().indexId())).contains(independent);
                assertThat(commitProcessed(db, head)).isFalse();
            } else {
                assertThat(replay.snapshotId()).isEqualTo(later.snapshotId());
                assertThat(commitProcessed(db, head)).isTrue();
            }
            assertThat(commitProcessed(db, later)).isFalse();
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot observe causal index publication", failure);
        }
    }

    private record PinObservation(String attempt, String snapshot, String state, String owner) {}

    private static List<PinObservation> originalPinRows(DataSource db, IndexDescriptor index) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "SELECT attempt_owner,source_snapshot,state,physical_owner_identity "
                        + "FROM index_scalar_snapshot_pins WHERE index_id=? AND generation=? ORDER BY attempt_owner")) {
            statement.setString(1, index.indexId());
            statement.setInt(2, index.generation());
            try (var rows = statement.executeQuery()) {
                var observations = new ArrayList<PinObservation>();
                while (rows.next()) {
                    observations.add(new PinObservation(rows.getString(1), rows.getString(2),
                            rows.getString(3), rows.getString(4)));
                }
                return observations;
            }
        }
    }

    private static boolean commitProcessed(DataSource db, CommitEvent event) throws Exception {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(
                "SELECT processed FROM index_commit_log WHERE tenant_id=? AND commit_fingerprint=?")) {
            statement.setString(1, event.tenantId());
            statement.setString(2, event.commitFingerprint());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                boolean processed = rows.getBoolean(1);
                assertThat(rows.next()).isFalse();
                return processed;
            }
        }
    }

    private static List<IndexDescriptor> orderedIndexes(List<?> indexes) {
        return indexes.stream().map(IndexDescriptor.class::cast)
                .sorted(Comparator.comparing(IndexDescriptor::indexName)).toList();
    }

    /** Only stabilizes the unspecified DB result ordering; all state/IO calls are actual PG. */
    private static IndexMetadataStore orderedStore(JdbcIndexMetadataStore store) {
        return (IndexMetadataStore) Proxy.newProxyInstance(IndexMetadataStore.class.getClassLoader(),
                new Class<?>[] {IndexMetadataStore.class}, (proxy, method, arguments) -> {
                    try {
                        var result = method.invoke(store, arguments);
                        if (method.getName().equals("findIndexesByTable")) {
                            return orderedIndexes((List<?>) result);
                        }
                        return result;
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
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
        verifyGeneration(indexes, serializer, INDEX, snapshot, generation, files, expected);
    }

    private static void verifyGeneration(JdbcIndexMetadataStore indexes, IndexSerializer serializer, String indexId,
            String snapshot, int generation, List<DataFile> files, Integer... expected) throws Exception {
        var descriptor = indexes.findIndex(indexId).orElseThrow();
        assertThat(descriptor.state()).isEqualTo(IndexState.READY);
        assertThat(descriptor.generation()).isEqualTo(generation);
        var active = indexes.findActiveIndexGeneration(indexId).orElseThrow();
        assertThat(active.sourceSnapshot()).isEqualTo(snapshot);
        assertThat(active.generation()).isEqualTo(generation);
        var mappings = indexes.getIndexFileMappings(indexId).stream()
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
