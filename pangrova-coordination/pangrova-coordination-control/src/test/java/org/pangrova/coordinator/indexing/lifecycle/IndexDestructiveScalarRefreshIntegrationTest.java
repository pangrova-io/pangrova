package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.index.CommitEvent;
import org.pangrova.connector.api.index.predicate.EqualTo;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.connector.iceberg.handle.IcebergColumnHandle;
import org.pangrova.connector.iceberg.write.IcebergDeleteWriter;
import org.pangrova.coordinator.indexing.IndexAwareSplitFetcher;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.coordinator.indexing.ddl.DeferredSnapshotPinProvider;
import org.pangrova.coordinator.indexing.ddl.IndexBuildServices;
import org.pangrova.coordinator.indexing.ddl.IndexDdlContext;
import org.pangrova.coordinator.indexing.ddl.IndexDdlExecutor;
import org.pangrova.coordinator.indexing.ddl.IndexSourceAuthority;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.evaluation.IndexEvaluatedSplit;
import org.pangrova.indexing.api.pruning.IndexHint;
import org.pangrova.indexing.build.IndexBuildContext;
import org.pangrova.indexing.build.IndexBuildCoordinator;
import org.pangrova.indexing.codec.data.IndexSerializer;
import org.pangrova.indexing.codec.data.TypeSerializerRegistry;
import org.pangrova.indexing.config.IndexingConfig;
import org.pangrova.indexing.config.ConsistencyConfig;
import org.pangrova.indexing.config.LifecycleConfig;
import org.pangrova.indexing.pruning.IndexEvalConfig;
import org.pangrova.indexing.pruning.IndexSplitFilter;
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
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcIndexMetadataStore;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.protocol.index.IndexEvalHintProtoCodec;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;
import org.pangrova.types.enums.PangrovaType;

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
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

/** Actual SDK position-delete visibility, durable incremental refresh, fresh artifact-byte oracle. */
class IndexDestructiveScalarRefreshIntegrationTest {
    private static final String TENANT = "scalar-destructive";
    private static final QualifiedTableName TABLE = new QualifiedTableName("cat", "db", "items");
    private static final SchemaTableName RELATION = new SchemaTableName("db", "items");

    @TempDir Path directory;

    @Test
    void manifestMetadataMismatchRepairsCurrentAndPreventsForwardReuse() throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("scalar_manifest_integrity");
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("manifest-wh").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                            Types.NestedField.required(2, "region", Types.StringType.get())));
            var first = dataFile(table, "first", "east", 3, 9);
            table.newAppend().appendFile(first).commit();
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new Fixture(db, connector, directory.resolve("manifest-indexes"))) {
                String id = fixture.create("manifest_integrity");
                var base = fixture.indexes.findIndex(id).orElseThrow();
                var initial = fixture.mappings(id);
                var pins = IndexSourceAuthority.forDescriptor(
                        fixture.indexes, fixture.services, fixture.resolver, base).resolveSnapshotPinProvider();
                var oldPins = pins.getSnapshotPinsForIndex("cat", "db", "items", id);
                assertThat(oldPins).isNotEmpty();
                corruptManifestDigest(db, id);
                var damaged = fixture.indexes.findActiveIndexGeneration(id).orElseThrow();
                try (var disabled = fixture.checker(false)) {
                    disabled.checkAll();
                }
                var stale = fixture.indexes.findIndex(id).orElseThrow();
                assertThat(stale.state()).isEqualTo(IndexState.STALE);
                assertThat(stale.staleReason()).isEqualTo(IndexConsistencyChecker.CURRENT_COVERAGE_MISMATCH);
                assertThat(fixture.indexes.findActiveIndexGeneration(id)).contains(damaged);
                fixture.checker.checkAll();
                var repaired = fixture.mappings(id);
                assertThat(repaired.get(first.location()).indexFilePath())
                        .isNotEqualTo(initial.get(first.location()).indexFilePath());
                fixture.assertFreshArtifacts(id, "fresh_manifest_repair");

                // The forward delta has an unchanged physical file, but the
                // damaged base metadata cannot authorize copying that mapping.
                corruptManifestDigest(db, id);
                var second = dataFile(table, "second", "west", 4, 11);
                table.newAppend().appendFile(second).commit();
                var prior = fixture.indexes.findIndex(id).orElseThrow();
                var oldPublication = fixture.indexes.findActiveIndexGeneration(id).orElseThrow();
                var reservations = new java.util.concurrent.atomic.AtomicInteger();
                var observedStore = (IndexMetadataStore) java.lang.reflect.Proxy.newProxyInstance(
                        IndexMetadataStore.class.getClassLoader(), new Class<?>[] {IndexMetadataStore.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("beginIndexGeneration") && id.equals(args[0])
                                    && reservations.incrementAndGet() == 2) {
                                var parked = fixture.indexes.findIndex(id).orElseThrow();
                                assertThat(parked.state()).isEqualTo(IndexState.STALE);
                                assertThat(parked.staleReason())
                                        .isEqualTo(IndexConsistencyChecker.CURRENT_COVERAGE_MISMATCH);
                                assertThat(fixture.indexes.findActiveIndexGeneration(id)).contains(oldPublication);
                            }
                            try {
                                return method.invoke(fixture.indexes, args);
                            } catch (java.lang.reflect.InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
                try (var maintenance = fixture.checker(observedStore, true)) {
                    maintenance.checkAll();
                }
                assertThat(reservations).hasValue(2);
                assertThat(fixture.indexes.findIndex(id).orElseThrow().generation())
                        .isEqualTo(prior.generation() + 1);
                assertThat(fixture.mappings(id).get(first.location()).indexFilePath())
                        .isNotEqualTo(repaired.get(first.location()).indexFilePath());
                assertThat(fixture.indexes.getIndexFileMappings(id)).containsAll(initial.values())
                        .containsAll(repaired.values());
                assertThat(pins.getSnapshotPinsForIndex("cat", "db", "items", id)).containsAll(oldPins);
                fixture.assertFreshArtifacts(id, "fresh_forward_manifest");
                fixture.assertVisible(id, snapshot(table), List.of(3L, 9L, 4L, 11L), List.of(3L, 4L, 99L));
            }
        }
    }

    private static void corruptManifestDigest(DataSource db, String id) throws java.sql.SQLException {
        try (var connection = db.getConnection();
             var update = connection.prepareStatement(
                     "UPDATE index_generation_manifests SET manifest_sha256=? WHERE index_id=? AND state='ACTIVE'")) {
            update.setString(1, "b".repeat(64));
            update.setString(2, id);
            assertThat(update.executeUpdate()).isEqualTo(1);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void incompatibleCurrentEnvelopeOrOwnerRequiresExplicitVerifiedReplacement(boolean owner) throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("scalar_unqualified_format");
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("format-wh").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                            Types.NestedField.required(2, "region", Types.StringType.get())));
            var file = dataFile(table, "actual-source", "east", 3, 9);
            table.newAppend().appendFile(file).commit();
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new Fixture(db, connector, directory.resolve("format-indexes"))) {
                String id = fixture.create("current_format");
                var base = fixture.indexes.findIndex(id).orElseThrow();
                var oldMappings = fixture.mappings(id);
                var pins = IndexSourceAuthority.forDescriptor(
                        fixture.indexes, fixture.services, fixture.resolver, base).resolveSnapshotPinProvider();
                var oldPins = pins.getSnapshotPinsForIndex("cat", "db", "items", id);
                assertThat(oldPins).isNotEmpty();
                try (var connection = db.getConnection();
                     var update = connection.prepareStatement(owner
                             ? "UPDATE index_generation_manifests SET scalar_source_owner_identity=? WHERE index_id=?"
                             : "UPDATE index_generation_manifests SET schema_sha256=? WHERE index_id=?")) {
                    update.setString(1, "b".repeat(64));
                    update.setString(2, id);
                    assertThat(update.executeUpdate()).isEqualTo(1);
                }
                var incompatible = fixture.indexes.findActiveIndexGeneration(id).orElseThrow();
                assertThat(incompatible.format().writerBuildId()).isEqualTo(
                        org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat.EXACT_SCALAR_SOURCE_OWNER_WRITER);
                assertThat(fixture.indexes.findPublishedIndexCandidates(TENANT, "cat", "db", "items",
                        snapshot(table), List.of("id"))).isEmpty();
                var selection = new org.pangrova.persistence.indexing.api.metadata.IndexFileSelection(
                        incompatible.generation(), incompatible.sourceSnapshot(),
                        incompatible.sourceId(), base.indexType());
                assertThat(fixture.indexes.batchGetIndexArtifacts(Map.of(id, selection), List.of(file.location())))
                        .isEmpty();
                try (var disabled = fixture.checker(false)) {
                    disabled.checkAll();
                }
                var stale = fixture.indexes.findIndex(id).orElseThrow();
                assertThat(stale.state()).isEqualTo(IndexState.STALE);
                assertThat(stale.staleReason()).isEqualTo(
                        org.pangrova.indexing.api.evolution.IndexSchemaRebuildPolicy.SOURCE_INCARNATION_UNVERIFIED);
                assertThat(fixture.indexes.findActiveIndexGeneration(id)).contains(incompatible);
                fixture.checker.checkAll();
                assertThat(fixture.indexes.findIndex(id)).contains(stale);
                assertThat(fixture.indexes.findIndexGenerationSnapshotReservation(
                        id, base.generation() + 1, snapshot(table))).isEmpty();
                fixture.rebuild("current_format");
                var repaired = fixture.indexes.findIndex(id).orElseThrow();
                assertThat(repaired.state()).isEqualTo(IndexState.READY);
                assertThat(repaired.generation()).isEqualTo(base.generation() + 1);
                assertThat(fixture.indexes.findActiveIndexGeneration(id)).hasValueSatisfying(active ->
                        assertThat(active.format().isExactScalar(repaired.indexType(), active.artifactType())).isTrue());
                assertThat(fixture.mappings(id).get(file.location()).indexFilePath())
                        .isNotEqualTo(oldMappings.get(file.location()).indexFilePath());
                assertThat(fixture.indexes.getIndexFileMappings(id)).containsAll(oldMappings.values());
                assertThat(pins.getSnapshotPinsForIndex("cat", "db", "items", id)).containsAll(oldPins);
                fixture.assertFreshArtifacts(id, "fresh_current_format");
                fixture.assertVisible(id, snapshot(table), List.of(3L, 9L), List.of(3L, 9L, 99L));
            }
        }
    }

    @Test
    void expiredScalarSnapshotUsesOriginalOwnerForFreshReplacementWithoutMappingReuse() throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("scalar_expired_owner");
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("expiry-wh").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"), new Schema(
                    Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.required(2, "region", Types.StringType.get())));
            var first = dataFile(table, "original", "east", 3, 9);
            table.newAppend().appendFile(first).commit();
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new Fixture(db, connector, directory.resolve("expiry-indexes"))) {
                String id = fixture.create("expired_owner");
                var prior = fixture.indexes.findActiveIndexGeneration(id).orElseThrow();
                var priorMapping = fixture.mappings(id).get(first.location());
                var second = dataFile(table, "later", "west", 4, 11);
                table.newAppend().appendFile(second).commit();
                assertThat(new DeferredSnapshotPinProvider(fixture.indexes, null, fixture.resolver)
                        .cleanupDrainedScalarPins(() -> true)).isGreaterThan(0);
                table.refresh();
                table.expireSnapshots().expireSnapshotId(Long.parseLong(prior.sourceSnapshot()))
                        .cleanExpiredFiles(false).commit();
                assertThat(table.snapshot(Long.parseLong(prior.sourceSnapshot()))).isNull();
                fixture.refreshUnobserved(id, table);
                var current = fixture.indexes.findActiveIndexGeneration(id).orElseThrow();
                assertThat(current.scalarSourceAuthority().orElseThrow().ownerIdentity()).isEqualTo(
                        prior.scalarSourceAuthority().orElseThrow().ownerIdentity());
                assertThat(current.sourceId()).isNotEqualTo(prior.sourceId());
                assertThat(fixture.mappings(id).get(first.location()).indexFilePath())
                        .isNotEqualTo(priorMapping.indexFilePath());
                fixture.assertFreshArtifacts(id, "fresh_after_expiry");
                fixture.assertVisible(id, snapshot(table), List.of(3L, 9L, 4L, 11L), List.of(3L, 4L, 99L));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void exactEmptyPublicationRepairsAndBuildsFirstSnapshot(boolean observedCommit) throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("scalar_empty_iceberg");
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("empty-wh").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TableIdentifier.of("db", "items"),
                    new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                            Types.NestedField.required(2, "region", Types.StringType.get())));
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new Fixture(db, connector, directory.resolve("empty-indexes"))) {
                String id = fixture.create("empty_index");
                var repaired = EmptyScalarLifecycleAssertions.repair(db, fixture.indexes, id, fixture::checker);
                String observed = fixture.create("empty_observed");
                String unknown = fixture.create("empty_unknown");
                ScalarHistoricalPublicationFixture.makeHistorical(db, unknown, "unqualified-source");
                var unknownPublication = fixture.indexes.findActiveIndexGeneration(unknown).orElseThrow();
                var accessors = IndexSourceAuthority.forDescriptor(
                        fixture.indexes, fixture.services, fixture.resolver, repaired);
                var captured = accessors.selectScalarSource(repaired);
                assertThat(accessors.selectedScalarFiles("cat", captured)).isEmpty();
                // A first append wins the exact EMPTY observation race. The
                // old selection cannot authorize a new empty publication.
                EmptyScalarLifecycleAssertions.corruptCount(db, id, repaired.generation());
                ScalarCoverageRepairAssertions.verifyConcurrentTransition(fixture.indexes, id,
                        paused -> fixture.checker(paused, false));
                var stale = fixture.indexes.findIndex(id).orElseThrow();
                var initial = fixture.indexes.findActiveIndexGeneration(id).orElseThrow();
                assertThat(stale.staleReason()).isEqualTo("operator_rebuild_requested");
                var data = dataFile(table, "first-empty-append", "east", 7, 11);
                table.newAppend().appendFile(data).commit();
                var refresher = new IndexGenerationRefresher(
                        new IndexCommitContext(fixture.indexes, fixture.services, fixture.resolver), null);
                assertThat(refresher.refresh(stale, IndexRefreshInput.emptyReplacement(captured))).isFalse();
                assertThat(fixture.indexes.findActiveIndexGeneration(id)).contains(initial);
                assertThat(fixture.indexes.findIndex(id)).contains(stale);
                // Exercise the same proof on an independent READY empty
                // publication, via the durable event or periodic maintenance.
                if (observedCommit) {
                    fixture.handler.onCommit(new CommitEvent(TENANT, "cat", "db", "items",
                            List.of(data.location()), List.of(), Instant.now(), snapshot(table),
                            CommitEventType.APPEND, Sha256Digests.sha256Hex("first:" + snapshot(table))));
                    fixture.handler.pollCommitLogOnce();
                    assertThat(fixture.indexes.findIndex(observed).orElseThrow().generation()).isEqualTo(1);
                }
                fixture.checker.checkAll();
                EmptyScalarLifecycleAssertions.assertQuarantined(db, fixture.indexes, unknownPublication);
                assertThat(fixture.indexes.findIndex(observed).orElseThrow().generation()).isEqualTo(1);
                fixture.assertVisible(observed, snapshot(table), List.of(7L, 11L), List.of(7L, 11L, 99L));
                var ready = fixture.indexes.findIndex(id).orElseThrow();
                assertThat(ready.state()).isEqualTo(IndexState.READY);
                assertThat(ready.generation()).isEqualTo(stale.generation() + 1);
                assertThat(ready.lastIndexedSnapshotId()).isEqualTo(snapshot(table));
                fixture.assertFreshArtifacts(id, "fresh_first_append");
                fixture.assertVisible(id, snapshot(table), List.of(7L, 11L), List.of(7L, 11L, 99L));
                EmptyScalarLifecycleAssertions.assertRetained(db, id, repaired.generation(), "RETIRED");
                fixture.checker.checkAll();
                assertThat(fixture.indexes.findIndex(id)).contains(ready);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void recreatedEmptySourceCannotRebindOldPublication(boolean alreadyAppended) throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("scalar_recreated_iceberg");
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("recreate-wh").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var name = TableIdentifier.of("db", "items");
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.required(2, "region", Types.StringType.get()));
            var originalUuid = catalog.createTable(name, schema).uuid();
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new Fixture(db, connector, directory.resolve("recreate-indexes"))) {
                String id = fixture.create("empty_index");
                var old = fixture.indexes.findActiveIndexGeneration(id).orElseThrow();
                assertThat(catalog.dropTable(name, true)).isTrue(); // Only test-owned empty fixture.
                var replacement = catalog.createTable(name, schema);
                assertThat(replacement.uuid()).isNotEqualTo(originalUuid);
                if (alreadyAppended) {
                    var data = dataFile(replacement, "new-owner", "east", 31);
                    replacement.newAppend().appendFile(data).commit();
                    fixture.handler.onCommit(new CommitEvent(TENANT, "cat", "db", "items",
                            List.of(data.location()), List.of(), Instant.now(), snapshot(replacement),
                            CommitEventType.APPEND, Sha256Digests.sha256Hex("new:" + snapshot(replacement))));
                    fixture.handler.pollCommitLogOnce();
                }
                fixture.checker.checkAll();
                EmptyScalarLifecycleAssertions.assertQuarantined(db, fixture.indexes, old);
                fixture.checker.checkAll();
                EmptyScalarLifecycleAssertions.assertQuarantined(db, fixture.indexes, old);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void positionDeleteAndCopyOnWriteReuseOnlyUnchangedPhysicalValues(boolean partitioned) throws Exception {
        var db = SharedPostgresContainer.migratedDataSource("scalar_position_delete");
        try (var catalog = new HadoopCatalog(new Configuration(), directory.resolve("wh").toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.required(2, "region", Types.StringType.get()));
            var spec = partitioned ? org.apache.iceberg.PartitionSpec.builderFor(schema).identity("region").build()
                    : org.apache.iceberg.PartitionSpec.unpartitioned();
            var table = catalog.createTable(TableIdentifier.of("db", "items"),
                    schema, spec, Map.of("format-version", "2"));
            var first = dataFile(table, "first", "east", 1, 2);
            var second = dataFile(table, "second", "west", 3, 4);
            table.newAppend().appendFile(first).appendFile(second).commit();
            String initialSnapshot = snapshot(table);
            var connector = new IcebergConnector("cat", catalog, new HadoopFileIO(new Configuration()), Set.of());
            try (var fixture = new Fixture(db, connector, directory.resolve("indexes"))) {
                String maintained = fixture.create("maintained");
                var initial = fixture.mappings(maintained);
                var initialDescriptor = fixture.indexes.findIndex(maintained).orElseThrow();
                var pins = IndexSourceAuthority.forDescriptor(
                        fixture.indexes, fixture.services, fixture.resolver, initialDescriptor).resolveSnapshotPinProvider();
                var initialPins = pins.getSnapshotPinsForIndex("cat", "db", "items", maintained);
                assertThat(initialPins).isNotEmpty();

                var delete = positionDelete(table, first);
                table.newRowDelta().addDeletes(delete).commit();
                String deletedSnapshot = snapshot(table);
                fixture.refresh(maintained, table, CommitEventType.DELETE, List.of(), List.of());
                var afterDelete = fixture.mappings(maintained);
                assertThat(afterDelete.keySet()).containsExactlyInAnyOrderElementsOf(initial.keySet());
                initial.forEach((path, mapping) -> assertSameArtifact(afterDelete.get(path), mapping));
                assertThat(fixture.indexes.getIndexFileMappings(maintained)).containsAll(initial.values());
                assertThat(pins.getSnapshotPinsForIndex("cat", "db", "items", maintained)).containsAll(initialPins);
                fixture.assertFreshArtifacts(maintained, "fresh_after_delete");
                fixture.assertVisible(maintained, deletedSnapshot, List.of(2L, 3L, 4L), List.of(1L, 2L, 3L, 99L));
                assertThat(fixture.readVisible(initialSnapshot, null, null).rows())
                        .containsExactlyInAnyOrder(1L, 2L, 3L, 4L);

                var rewritten = dataFile(table, "rewritten", "east", 22, 5);
                table.newOverwrite().deleteFile(first).addFile(rewritten).commit();
                String rewrittenSnapshot = snapshot(table);
                fixture.refresh(maintained, table, CommitEventType.MERGE,
                        List.of(rewritten.location()), List.of(first.location()));
                var afterMerge = fixture.mappings(maintained);
                assertThat(afterMerge.keySet()).containsExactlyInAnyOrder(second.location(), rewritten.location());
                assertSameArtifact(afterMerge.get(second.location()), afterDelete.get(second.location()));
                assertThat(afterMerge).doesNotContainKey(first.location());
                assertThat(fixture.indexes.getIndexFileMappings(maintained)).containsAll(afterDelete.values());
                fixture.assertFreshArtifacts(maintained, "fresh_after_merge");
                fixture.assertVisible(maintained, rewrittenSnapshot, List.of(22L, 5L, 3L, 4L),
                        List.of(1L, 2L, 3L, 5L, 22L, 99L));

                // An ordinary external position delete may arrive without a
                // durable event. READY maintenance must examine actual SDK metadata.
                table.newRowDelta().addDeletes(positionDelete(table, second)).commit();
                String unobservedSnapshot = snapshot(table);
                fixture.refreshUnobserved(maintained, table);
                var afterUnobserved = fixture.mappings(maintained);
                afterMerge.forEach((path, mapping) -> assertSameArtifact(afterUnobserved.get(path), mapping));
                fixture.assertFreshArtifacts(maintained, "fresh_unobserved_delete");
                fixture.assertVisible(maintained, unobservedSnapshot, List.of(22L, 5L, 4L),
                        List.of(3L, 4L, 5L, 22L, 99L));

                String repair = fixture.create("same_snapshot_coverage_repair");
                ScalarCoverageRepairAssertions.verifyRepair(fixture.indexes, fixture.services, fixture.resolver,
                        repair, rewritten.location(), fixture::checker, !partitioned);
                fixture.assertFreshArtifacts(repair, "fresh_coverage_repair");
                fixture.assertVisible(repair, unobservedSnapshot, List.of(22L, 5L, 4L),
                        List.of(3L, 4L, 5L, 22L, 99L));

                if (!partitioned) {
                    assertEqualityDeleteRemainsUnsupported(fixture, table, maintained, afterUnobserved);
                }
                assertSameSnapshotStaleNeedsFullRebuild(fixture, maintained);
            }
        }
    }

    private static void assertEqualityDeleteRemainsUnsupported(Fixture fixture, Table table,
            String maintained, Map<String, IndexFileMapping> afterMerge) throws Exception {
        var equalitySchema = new Schema(table.schema().findField("id"));
        var equalRow = GenericRecord.create(equalitySchema);
        equalRow.setField("id", 4L);
        var equality = IcebergDeleteWriter.buildEqualityDeleteFile(
                table, new int[] {1}, equalitySchema, List.of(equalRow));
        table.newRowDelta().addDeletes(equality).commit();
        fixture.refreshUnobserved(maintained, table);
        var afterUnsupported = fixture.mappings(maintained);
        afterMerge.forEach((path, mapping) ->
                assertThat(afterUnsupported.get(path).indexFilePath()).isNotEqualTo(mapping.indexFilePath()));
        assertThatThrownBy(() -> fixture.readVisible(snapshot(table), null, null))
                .hasMessageContaining("equality deletes are not supported");

        // The same refusal is required after an observed destructive event.
        equalRow.setField("id", 5L);
        var secondEquality = IcebergDeleteWriter.buildEqualityDeleteFile(
                table, new int[] {1}, equalitySchema, List.of(equalRow));
        table.newRowDelta().addDeletes(secondEquality).commit();
        fixture.refresh(maintained, table, CommitEventType.DELETE, List.of(), List.of());
        var afterObserved = fixture.mappings(maintained);
        afterUnsupported.forEach((path, mapping) ->
                assertThat(afterObserved.get(path).indexFilePath()).isNotEqualTo(mapping.indexFilePath()));
        assertThatThrownBy(() -> fixture.readVisible(snapshot(table), null, null))
                .hasMessageContaining("equality deletes are not supported");
    }

    private static void assertSameSnapshotStaleNeedsFullRebuild(Fixture fixture, String maintained) {
        var before = fixture.mappings(maintained);
        var current = fixture.indexes.findIndex(maintained).orElseThrow();
        assertThat(fixture.indexes.updateIndexState(maintained, IndexState.STALE.name(), Instant.now(),
                "source_delete_commit", current.updatedAt(), current.state().name(), current.generation())).isTrue();
        fixture.checker.checkAll();
        assertThat(fixture.indexes.findIndex(maintained).orElseThrow().generation())
                .isEqualTo(current.generation() + 1);
        var after = fixture.mappings(maintained);
        before.forEach((path, mapping) ->
                assertThat(after.get(path).indexFilePath()).isNotEqualTo(mapping.indexFilePath()));
    }

    private static org.apache.iceberg.DeleteFile positionDelete(Table table, DataFile source) throws Exception {
        if (table.spec().isUnpartitioned()) {
            return IcebergDeleteWriter.buildPositionDeleteFile(table, source.location(), List.of(0L));
        }
        // Official SDK writer with the actual partition tuple from the selected
        // file. No display-path derivation or handwritten delete bytes.
        var output = table.io().newOutputFile(table.location() + "/data/" + java.util.UUID.randomUUID() + "-position-delete.parquet");
        var writer = Parquet.writeDeletes(output).setAll(table.properties())
                .metricsConfig(org.apache.iceberg.MetricsConfig.forPositionDelete())
                .withSpec(table.spec()).withPartition(source.partition())
                .overwrite().<org.apache.iceberg.data.Record>buildPositionWriter();
        try (writer) {
            writer.write(org.apache.iceberg.deletes.PositionDelete.<org.apache.iceberg.data.Record>create()
                    .set(source.location(), 0L));
        }
        return writer.toDeleteFile();
    }

    private static String snapshot(Table table) {
        return Long.toString(table.currentSnapshot().snapshotId());
    }

    private static DataFile dataFile(Table table, String name, String region, long... ids) throws Exception {
        String path = table.location() + "/data/" + name + ".parquet";
        try (var out = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).build()) {
            for (long id : ids) {
                var record = GenericRecord.create(table.schema());
                record.setField("id", id);
                record.setField("region", region);
                out.add(record);
            }
        }
        var data = DataFiles.builder(table.spec()).withPath(path).withFormat("parquet").withRecordCount(ids.length)
                .withFileSizeInBytes(table.io().newInputFile(path).getLength());
        if (table.spec().isPartitioned()) data.withPartitionPath("region=" + region);
        return data.build();
    }

    private static void assertSameArtifact(IndexFileMapping current, IndexFileMapping previous) {
        assertThat(current.indexFilePath()).isEqualTo(previous.indexFilePath());
        assertThat(current.checksum()).isEqualTo(previous.checksum());
        assertThat(current.generation()).isGreaterThan(previous.generation());
    }

    private record ScanResult(List<Long> rows, int retainedSplits) {}

    private static final class Fixture implements AutoCloseable {
        private final IcebergConnector connector;
        private final JdbcIndexMetadataStore indexes;
        private final CatalogRegistry registry;
        private final ConnectorAccessorResolver resolver;
        private final IndexBuildCoordinator builds;
        private final IndexBuildServices services;
        private final IndexConsistencyChecker checker;
        private final String indexBasePath;
        private final IndexCommitHandler handler;
        private final IndexSerializer serializer;
        private final BTreeStrategyProvider strategy = new BTreeStrategyProvider();

        Fixture(DataSource db, IcebergConnector connector, Path indexDirectory) {
            this.connector = connector;
            indexes = new JdbcIndexMetadataStore(db, TableWriteAuthorityFixture.create()::requireCurrent);
            GenerationAuthorityFixtures.provision(db, TENANT, "builder",
                    DeferredAuthorizationScope.raw(TABLE, Set.of("id"), TABLE));
            registry = new CatalogRegistry(memoryTableStores(), new PostgresCatalogDeploymentRepository(db),
                    descriptor -> new ConnectorCatalogHandle(descriptor, connector), null, null);
            registry.register(new CatalogDescriptor("cat", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of(), "", Set.of(TENANT)));
            resolver = new ConnectorAccessorResolver(registry);
            var providers = new IndexEngineRegistry(List.of(strategy));
            serializer = new IndexSerializer(TypeSerializerRegistry.fromStrategies(providers.providers()), true);
            indexBasePath = indexDirectory.toUri().toString();
            var config = new IndexingConfig(indexBasePath, false, null, null);
            builds = new IndexBuildCoordinator(new IndexBuildContext(config, providers, new IndexStorageManager(),
                    serializer, new JdbcIndexBuildClaimRepository(db), new MetadataBackedGenerationChecker(indexes),
                    new DeferredSnapshotPinProvider(indexes, null, resolver), null), null);
            services = new IndexBuildServices(builds, null);
            checker = new IndexConsistencyChecker(new IndexConsistencyContext(indexes, services, resolver, config,
                    new MaintenanceLeaderElection(new InMemoryDistributedLease(), "delete-checker")), null);
            handler = new IndexCommitHandler(new IndexCommitContext(indexes, services, resolver), null,
                    new MaintenanceLeaderElection(new InMemoryDistributedLease(), "delete-events"), 16);
        }

        IndexConsistencyChecker checker(boolean automatic) {
            return checker(indexes, automatic);
        }

        IndexConsistencyChecker checker(IndexMetadataStore store, boolean automatic) {
            var config = new IndexingConfig(indexBasePath, false, null,
                    new LifecycleConfig(null, new ConsistencyConfig(30, 0.8, automatic, 2), null));
            return new IndexConsistencyChecker(new IndexConsistencyContext(store, services, resolver, config,
                    new MaintenanceLeaderElection(new InMemoryDistributedLease(), "coverage-checker")), null);
        }

        String create(String name) {
            try (var ddl = new IndexDdlExecutor(
                    new IndexDdlContext(indexes, services, registry, resolver), null)) {
                ddl.executeCreateIndex(new CreateIndexStatement(name,
                        org.pangrova.parser.api.ast.Identifier.of("cat", "db", "items"),
                        List.of("id"), "BTREE", false, Map.of(), true), actor());
            }
            return indexes.findIndexesByTable(TENANT, "cat", "db", "items").stream()
                    .filter(index -> index.indexName().equals(name)).findFirst().orElseThrow().indexId();
        }

        void rebuild(String name) {
            try (var ddl = new IndexDdlExecutor(
                    new IndexDdlContext(indexes, services, registry, resolver), null)) {
                ddl.executeAlterIndex(new org.pangrova.parser.api.ast.statement.AlterIndexStatement(name,
                        org.pangrova.parser.api.ast.Identifier.of("cat", "db", "items")), actor());
            }
        }

        Map<String, IndexFileMapping> mappings(String indexId) {
            var descriptor = indexes.findIndex(indexId).orElseThrow();
            assertThat(descriptor.state()).isEqualTo(IndexState.READY);
            return indexes.getIndexFileMappings(indexId).stream()
                    .filter(mapping -> mapping.generation() == descriptor.generation())
                    .collect(Collectors.toUnmodifiableMap(IndexFileMapping::dataFilePath, Function.identity()));
        }

        void refresh(String id, Table table, CommitEventType type, List<String> added, List<String> removed) {
            int prior = indexes.findIndex(id).orElseThrow().generation();
            handler.onCommit(new CommitEvent(TENANT, "cat", "db", "items", added, removed,
                    Instant.now(), snapshot(table), type, Sha256Digests.sha256Hex(type + ":" + snapshot(table))));
            handler.pollCommitLogOnce();
            var stale = indexes.findIndex(id).orElseThrow();
            assertThat(stale.state()).isEqualTo(IndexState.STALE);
            assertThat(stale.staleReason()).isEqualTo("source_delete_commit");
            checker.checkAll();
            var ready = indexes.findIndex(id).orElseThrow();
            assertThat(ready.state()).isEqualTo(IndexState.READY);
            assertThat(ready.generation()).isEqualTo(prior + 1);
            assertThat(ready.lastIndexedSnapshotId()).isEqualTo(snapshot(table));
        }

        void refreshUnobserved(String id, Table table) {
            var prior = indexes.findIndex(id).orElseThrow();
            assertThat(prior.state()).isEqualTo(IndexState.READY);
            checker.checkAll();
            var ready = indexes.findIndex(id).orElseThrow();
            assertThat(ready.state()).isEqualTo(IndexState.READY);
            assertThat(ready.generation()).isEqualTo(prior.generation() + 1);
            assertThat(ready.lastIndexedSnapshotId()).isEqualTo(snapshot(table));
        }

        void assertFreshArtifacts(String maintained, String freshName) throws Exception {
            var actual = mappings(maintained);
            var fresh = mappings(create(freshName));
            assertThat(actual.keySet()).isEqualTo(fresh.keySet());
            for (var entry : actual.entrySet()) {
                var mapping = entry.getValue();
                var oracle = fresh.get(entry.getKey());
                // Compare actual bytes, not only query row counts or mapping metadata.
                assertThat(Files.readAllBytes(Path.of(URI.create(mapping.indexFilePath()))))
                        .containsExactly(Files.readAllBytes(Path.of(URI.create(oracle.indexFilePath()))));
                assertThat(mapping.checksum()).isEqualTo(oracle.checksum());
            }
        }

        void assertVisible(String id, String snapshot, List<Long> expected, List<Long> probes) throws Exception {
            assertThat(readVisible(snapshot, null, null).rows()).containsExactlyInAnyOrderElementsOf(expected);
            var index = indexes.findIndex(id).orElseThrow();
            for (long value : probes) {
                var result = readVisible(snapshot, index, value);
                assertThat(result.rows()).containsExactlyInAnyOrderElementsOf(
                        expected.stream().filter(row -> row == value).toList());
                if (value == 99L) assertThat(result.retainedSplits()).isZero();
                // A value represented only by a now-deleted physical row may
                // keep its file but the ordinary snapshot reader must remove it.
                if ((value == 1L && expected.contains(2L))
                        || (value == 3L && expected.contains(4L) && !expected.contains(3L))) {
                    assertThat(result.retainedSplits()).isPositive();
                }
            }
        }

        ScanResult readVisible(String snapshot, IndexDescriptor index, Long predicate) throws Exception {
            var query = new TestConnectorQuery("visible-" + java.util.UUID.randomUUID(),
                    "builder", TENANT, Map.of());
            var session = query.session("cat", "db");
            var metadata = connector.getMetadata(session);
            metadata.beginQuery(query.authority());
            try {
                var handle = metadata.getPhysicalTableHandle(session, RELATION).withTimeTravelSnapshot(snapshot);
                var selected = metadata.bindRead(session, handle);
                var source = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("cat", "db", "items")), Constraint.EMPTY, List.of("id"), Optional.of(selected));
                List<ConnectorSplit> splits = new ArrayList<>();
                var planned = connector.getSplitManager().getBoundSplits(ConnectorTransactionHandle.empty(),
                        session, metadata, selected, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard());
                try {
                    while (!planned.isFinished()) splits.addAll(planned.getNextBatch(100));
                } finally {
                    planned.close();
                }
                List<ConnectorSplit> qualified = splits;
                if (index != null) {
                    var fetcher = new IndexAwareSplitFetcher(registry, null, indexes, new org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator());
                    assertThat(fetcher.lookupIndexesForQuery(TENANT, TABLE.toString(), "id",
                            List.of(source), Map.of())).contains(index);
                    try (var filter = new IndexSplitFilter(indexes, new IndexEvalConfig(null, 10000, 0))) {
                        qualified = filter.filterSplits(splits, List.of(new IndexHint(index, new EqualTo("id", predicate))),
                                "cat", null, snapshot, selected.sourceIdentity(), Map.of(), 0);
                    }
                }
                List<Long> values = new ArrayList<>();
                int retained = 0;
                for (var split : qualified) {
                    ConnectorSplit original = split;
                    if (index != null) {
                        assertThat(split).isInstanceOf(IndexEvaluatedSplit.class);
                        var evaluated = (IndexEvaluatedSplit) split;
                        original = evaluated.unwrap();
                        if (!keeps(evaluated)) continue;
                    }
                    retained++;
                    var pageSource = connector.getPageSourceProvider().createPageSource(
                            ConnectorTransactionHandle.empty(), session, original, selected.handle(),
                            List.of(new IcebergColumnHandle(1, "id", PangrovaType.BIGINT)), DynamicFilter.ALL);
                    try {
                        while (!pageSource.isFinished()) {
                            var page = pageSource.getNextPage();
                            if (page != null) {
                                for (var row : page.rows()) {
                                    long value = ((Number) row.getRaw("id")).longValue();
                                    if (predicate == null || predicate == value) values.add(value);
                                }
                            }
                        }
                    } finally {
                        pageSource.close();
                    }
                }
                return new ScanResult(List.copyOf(values), retained);
            } finally {
                query.seal();
                metadata.cleanupQuery(query.authority());
                query.retire();
            }
        }

        private boolean keeps(IndexEvaluatedSplit evaluated) throws Exception {
            var raw = CanonicalConnectorSplit.from(evaluated.unwrap());
            var withHints = IndexEvalHintProtoCodec.withHints(raw, evaluated.evalResult());
            // File-pruning wire metadata must preserve all target delete descriptors.
            assertThat(withHints.getFileDetail().getIceberg()).isEqualTo(raw.getFileDetail().getIceberg());
            var hints = IndexEvalHintProtoCodec.extractHints(withHints);
            assertThat(hints).hasSize(1);
            var hint = hints.get(0);
            byte[] bytes = Files.readAllBytes(Path.of(URI.create(hint.indexFilePath())));
            assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(hint.checksum());
            // JVM strategy is a component oracle for the scalar artifact;
            // no claim of running the hosted Native TaskRunner is made here.
            return strategy.evaluate(serializer.deserialize(bytes).orElseThrow(), hint.predicate())
                    != IndexEvalResult.SKIP;
        }

        private static QuerySession actor() {
            return new QuerySession("scalar-destructive", Map.of(),
                    new UserIdentity("builder", Set.of(), Map.of(), Instant.EPOCH), TENANT, Optional.empty(),
                    new OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        }

        @Override public void close() {
            handler.close();
            checker.close();
            builds.close();
            registry.shutdown();
        }
    }
}
