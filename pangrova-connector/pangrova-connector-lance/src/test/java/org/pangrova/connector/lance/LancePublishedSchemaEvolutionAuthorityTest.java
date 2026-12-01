package org.pangrova.connector.lance;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import com.lancedb.lance.WriteParams;
import com.lancedb.lance.schema.ColumnAlteration;
import org.apache.arrow.c.ArrowArrayStream;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration.StorageMode;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.FieldEvidence;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.HashMap;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real independent SDK historical manifest fixtures; no V189 target is prepared or accepted by this test. */
class LancePublishedSchemaEvolutionAuthorityTest {
    private static final String CATALOG = "lance_schema";
    private static final String TENANT = "tenant-a";
    private static final SchemaTableName TABLE = new SchemaTableName("db", "records");
    private static final String EXECUTION = "rename-column";
    private static final Duration LEASE = Duration.ofMinutes(2);

    @TempDir Path warehouse;

    @Test
    void actualHistoricalFileDeclarationUsesAcceptedSelectedSchemaWithoutReadingDataFiles() throws Exception {
        var source = MigratedPostgres.create();
        var uri = warehouse.resolve("file-declaration.lance");
        var history = fileHistory(uri);
        var deployment = installHistoricalFixture(source, history);
        var fixture = authority(source, deployment);
        var catalog = catalogFixtureWire(deployment);
        // No row payload exists at these original fixture paths during metadata observations.
        // The temporary local data directory is restored even if the proof fails.
        Path data = uri.resolve("data");
        Path held = warehouse.resolve("held-data");
        Files.move(data, held);
        try (var allocator = new RootAllocator(64L * 1024 * 1024)) {
            var calls = new AtomicInteger();
            var control = LancePartitionSplitSourceTest.control((reference, after, limit) -> {
                calls.incrementAndGet();
                return sdkPage(allocator, reference, catalog, after, limit);
            });
            var connector = new LanceConnector(CATALOG, warehouse.toString(), Map.of(),
                    Optional.of(control), Optional.of(fixture.catalog()));
            var session = session();
            var metadata = connector.getMetadata(session);
            var live = metadata.getTableHandle(session, TABLE);
            assertThat(metadata.getFileColumnDeclarations(session, live)).containsExactly(
                    new FileColumnDeclaration("attachment", StorageMode.MANAGED));
            assertThat(metadata.getFileColumnDeclarations(session, live.withTimeTravelSnapshot("1"))).containsExactly(
                    new FileColumnDeclaration("payload", StorageMode.MANAGED));
            assertThat(calls.get()).isEqualTo(2);
        } finally {
            Files.move(held, data);
        }
    }

    private static List<Observed> fileHistory(Path uri) throws Exception {
        String tableId = UUID.randomUUID().toString();
        try (var allocator = new RootAllocator(64L * 1024 * 1024);
                var sdk = createFileSdkDataset(allocator, uri)) {
            assertThat(sdk.version()).isEqualTo(1);
            var initial = manifests(uri);
            var before = observe(sdk, uri, tableId, initial.get(0), managedFile("payload"));
            assertThat(fileDigests(sdk, uri)).isNotEmpty();
            sdk.alterColumns(List.of(new ColumnAlteration.Builder("payload").rename("attachment").build()));
            var next = manifests(uri).stream().filter(path -> !initial.contains(path)).findFirst().orElseThrow();
            try (var selected = Dataset.open(allocator, uri.toString(), new ReadOptions.Builder().setVersion(2).build())) {
                return List.of(before, observe(selected, uri, tableId, next, managedFile("attachment")));
            }
        }
    }

    private static Map<String, String> managedFile(String name) {
        return Map.of(FileColumnDeclaration.COLUMN_PREFIX + name, "true",
                FileColumnDeclaration.STORAGE_PREFIX + name, "MANAGED");
    }

    @Test
    void v188UpgradeRetainsExactRenameIntentWithoutPublishingTarget() throws Exception {
        var source = SharedPostgres.isolatedDataSource();
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("188").load().migrate();
        var pair = sdkPair();
        var deployment = installHistoricalFixture(source, List.of(pair.before()));
        installLegacyPendingFixture(source, deployment, pair.before().state());
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();

        var fixture = authority(source, deployment);
        var base = fixture.catalog().snapshot(pair.before().state());
        assertThat(fixture.catalog().acceptedExactClosure(base.reference())).isEmpty();
        assertThat(base.reference().manifestSha256()).containsExactly(digest(pair.before().manifest()));
        var store = new LanceCatalogStore(fixture.catalog());
        var accepted = store.loadSnapshot(store.load(CATALOG, TENANT, TABLE));
        var intent = LanceSchemaEvolutionPlan.renameIntent(EXECUTION, accepted,
                pair.rename(), pair.after().state().schemaSha256());
        assertThat(intent.target().payload()).containsExactly(pair.after().state().payload());
        assertThat(intent.target().schemaSha256()).containsExactly(pair.after().state().schemaSha256());
        // The real local SDK fixture has no accepted remote exact receipt. Even a well-shaped
        // future candidate address must not upgrade that old history to a qualified publication proof.
        String candidate = hex(digest("fixture-candidate".getBytes(StandardCharsets.UTF_8)));
        var unqualified = new SourcePublicationReservation(base.table(), EXECUTION, candidate,
                "_pangrova/prepared/" + candidate + ".manifest", Optional.of(base.reference()));
        assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.requireExactScope(intent, unqualified))
                .hasMessageContaining("original exact storage scope");
        assertThatThrownBy(() -> fixture.catalog().recordSchemaEvolutionIntent(intent))
                .hasStackTraceContaining("unpublished source candidate");
        // Resolve only the isolated historical metadata fixture, which has never produced any object.
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            assertThat(statement.executeUpdate(
                    "UPDATE managed_source_publications SET state='ABORTED' WHERE execution_id='legacy-pending'"))
                    .isEqualTo(1);
        }
        fixture.catalog().recordSchemaEvolutionIntent(intent);
        fixture.catalog().recordSchemaEvolutionIntent(intent);
        requireStoredIntent(source, pair, fixture.owner().get().fencingToken());
        assertThat(fixture.catalog().load(base.table().key()).orElseThrow().version()).isEqualTo(1);
        assertThatThrownBy(() -> fixture.catalog().snapshot(pair.after().state())).hasMessageContaining("not visible");
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var row = statement.executeQuery("SELECT count(*) FROM managed_source_publications WHERE state='ACCEPTED'")) {
            assertThat(row.next()).isTrue();
            assertThat(row.getLong(1)).isEqualTo(1);
        }

        var differentRename = new SourceSchemaEvolutionIntent.RenameColumn(pair.rename().fieldId(), "label", "other");
        assertThatThrownBy(() -> fixture.catalog().recordSchemaEvolutionIntent(
                LanceSchemaEvolutionPlan.renameIntent(EXECUTION, accepted,
                        differentRename, pair.after().state().schemaSha256())))
                .hasMessageContaining("replay differs");
        var original = fixture.owner().get();
        assertThat(fixture.anchors().yield(original)).isTrue();
        var recovery = fixture.anchors().tryAcquire(EXECUTION, "recovery", "process-2", LEASE).orElseThrow();
        assertThat(recovery.fencingToken()).isGreaterThan(original.fencingToken());
        fixture.owner().set(recovery);
        fixture.catalog().recordSchemaEvolutionIntent(intent);
        requireStoredIntent(source, pair, original.fencingToken());
        fixture.owner().set(original);
        assertThatThrownBy(() -> fixture.catalog().recordSchemaEvolutionIntent(intent))
                .isInstanceOf(RuntimeException.class);
        fixture.owner().set(recovery);
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            assertThatThrownBy(() -> statement.executeUpdate(
                    "UPDATE managed_source_schema_evolution_intents SET target_name='other'"))
                    .hasMessageContaining("immutable");
            assertThatThrownBy(() -> statement.execute("TRUNCATE managed_source_schema_evolution_intents"))
                    .hasMessageContaining("immutable");
        }
        assertThat(fixture.catalog().snapshot(pair.before().state()).reference().manifestSha256())
                .containsExactly(digest(pair.before().manifest()));
    }

    @Test
    void exactHistoricalDefinitionDoesNotUseCurrentRenameSchema() throws Exception {
        var source = MigratedPostgres.create();
        var pair = sdkPair();
        // Import both genuine previous SDK versions as an isolated historical-read fixture.
        // Neither is a V189 publication. The new intent path cannot advance this head.
        var deployment = installHistoricalFixture(source, List.of(pair.before(), pair.after()));
        var fixture = authority(source, deployment);
        var first = fixture.catalog().snapshot(pair.before().state());
        assertThat(first.reference().manifestSha256()).containsExactly(digest(pair.before().manifest()));
        assertThat(first.table().schemaSha256()).containsExactly(pair.before().state().schemaSha256());
        assertThat(first.table().payload()).containsExactly(pair.before().state().payload());
        var metadata = new LanceMetadata(CATALOG, warehouse.toString(),
                () -> new LanceCatalogStore(fixture.catalog()), Optional.empty());
        var session = session();
        var current = metadata.getTableHandle(session, TABLE);
        var selector = current.withTimeTravelSnapshot("1");
        assertThat(metadata.getTableIdentity(session, selector).orElseThrow().schemaFingerprint())
                .isEqualTo(hex(pair.before().state().schemaSha256()));
        assertThat(metadata.getTableIdentity(session, current).orElseThrow().schemaFingerprint())
                .isEqualTo(hex(pair.after().state().schemaSha256()));
        assertThat(metadata.observeVersion(session, selector)).contains(
                TableVersionToken.of("LANCE", pair.before().state().tableId(), "1", "2"));
        assertThat(metadata.observeVersion(session, current)).contains(
                TableVersionToken.of("LANCE", pair.after().state().tableId(), "2", "3"));
        assertThatThrownBy(() -> fixture.catalog().recordSchemaEvolutionIntent(
                new SourceSchemaEvolutionIntent(EXECUTION, first, pair.after().state(), pair.rename())))
                .isInstanceOf(RuntimeException.class);
        try (var connection = source.getConnection(); var query = connection.createStatement();
                var row = query.executeQuery("SELECT count(*) FROM managed_source_schema_evolution_intents")) {
            assertThat(row.next()).isTrue();
            assertThat(row.getLong(1)).isZero();
        }
    }

    @Test
    void boundReaderUsesOneExactHistoricalObservationAndPhysicalProjection() throws Exception {
        verifyBoundRead(MigratedPostgres.create(), warehouse);
    }

    static ConnectorReadSelection verifyBoundRead(DataSource source, Path warehouse) throws Exception {
        var test = new LancePublishedSchemaEvolutionAuthorityTest();
        test.warehouse = warehouse;
        return test.verifyBoundRead(source);
    }

    /** Shared cross-module historical SDK fixture, never a production Native publication. */
    /** Reuses the genuine historical SDK fixture without duplicating the retention test suite. */
    static RetainedSourceFixture openRetentionFixture(DataSource source, Path warehouse) throws Exception {
        Files.createDirectories(warehouse);
        var test = new LancePublishedSchemaEvolutionAuthorityTest();
        test.warehouse = warehouse;
        var pair = test.sdkPair();
        var deployment = test.installHistoricalFixture(source, List.of(pair.before(), pair.after()));
        var catalog = authority(source, deployment).catalog();
        return new RetainedSourceFixture(deployment, catalog, catalog.snapshot(pair.before().state()),
                catalog.snapshot(pair.after().state()));
    }

    static void installPendingRetentionFixture(DataSource source, RetainedSourceFixture fixture) throws Exception {
        installLegacyPendingFixture(source, fixture.deployment(), fixture.later().table());
    }

    record RetainedSourceFixture(SourceCatalogDeployment deployment, JdbcManagedSourceCatalog catalog,
            SourceSnapshot first, SourceSnapshot later) { }

    static LanceHistoricalReadFixture openHistoricalFixture(DataSource source, Path warehouse,
            java.util.function.Function<String, byte[]> catalogWire, boolean file) throws Exception {
        Files.createDirectories(warehouse);
        var test = new LancePublishedSchemaEvolutionAuthorityTest();
        test.warehouse = warehouse;
        Path uri = warehouse.resolve("file-declaration.lance");
        List<Observed> history;
        if (file) {
            history = fileHistory(uri);
        } else {
            var pair = test.sdkPair(true);
            history = List.of(pair.before(), pair.after());
        }
        var deployment = test.installHistoricalFixture(source, history);
        var fixture = authority(source, deployment);
        byte[] catalog = catalogWire.apply(CATALOG);
        var allocator = new RootAllocator(64L * 1024 * 1024);
        try {
            var control = LancePartitionSplitSourceTest.control(
                    (reference, after, limit) -> sdkPage(allocator, reference, catalog, after, limit));
            var connector = new LanceConnector(CATALOG, warehouse.toString(), Map.of(),
                    Optional.of(control), Optional.of(fixture.catalog()));
            var resources = file ? LanceHistoricalReadFixture.holdData(allocator, uri, warehouse) : allocator;
            return new LanceHistoricalReadFixture(CATALOG, TABLE, connector, resources);
        } catch (Exception | Error failure) {
            allocator.close();
            throw failure;
        }
    }

    private ConnectorReadSelection verifyBoundRead(DataSource source) throws Exception {
        var pair = sdkPair(true);
        var deployment = installHistoricalFixture(source, List.of(pair.before(), pair.after()));
        var fixture = authority(source, deployment);
        var catalog = catalogFixtureWire(deployment);
        var calls = new AtomicInteger();
        try (var allocator = new RootAllocator(64L * 1024 * 1024)) {
            // Independent actual Java SDK oracle. These are imported historical fixture manifests,
            // not a qualification of the production Rust FFI or a new publication route.
            var control = LancePartitionSplitSourceTest.control((reference, after, limit) -> {
                calls.incrementAndGet();
                return sdkPage(allocator, reference, catalog, after, limit);
            });
            var connector = new LanceConnector(CATALOG, warehouse.toString(), Map.of(),
                    Optional.of(control), Optional.of(fixture.catalog()));
            var session = session();
            var metadata = connector.getMetadata(session);
            var manager = connector.getSplitManager();
            var current = metadata.getTableHandle(session, TABLE);
            var historical = metadata.bindRead(session, current.withTimeTravelSnapshot("1"));
            assertThat(historical.declaration().metadata().columns()).containsExactly("id", "label");
            var latest = metadata.bindRead(session, current);
            assertThat(latest.declaration().metadata().columns()).containsExactly("id", "title");
            assertThat(historical.statistics().rowCount()).isEqualTo(3);
            assertThat(historical.statistics().sourceWorkUnits()).isEqualTo(3);
            assertThat(latest.statistics().sourceWorkUnits()).isEqualTo(3);
            assertThat(metadata.getTableStatistics(session, historical.handle())).isEqualTo(historical.statistics());
            requireSelectionParity(metadata, session, historical, latest);
            int before = calls.get();
            var splitSource = manager.getBoundSplits(ConnectorTransactionHandle.empty(), session, metadata,
                    historical, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard());
            try {
                // The production connector's metadata and split manager share one exact resolver.
                assertThat(calls).hasValue(before + 1);
                var splits = splitSource.getNextBatch(32);
                assertThat(splits).hasSize(3);
                assertThat(splits.stream().map(item -> (LanceDataSplit) item)
                        .mapToLong(item -> item.partition().physicalRows()).sum()).isEqualTo(3);
                var split = (LanceDataSplit) splits.get(0);
                assertThat(split.snapshot().version()).isOne();
                assertThat(split.snapshot().schemaSha256()).containsExactly(pair.before().state().schemaSha256());
                assertThat(split.table().columns()).extracting(LanceColumn::name).containsExactly("id", "label");
                assertThat(split.partition().physicalRows()).isOne();
                assertThat(splitSource.isFinished()).isTrue();
                assertThat(calls).hasValue(before + 2);
                assertThat(split.toDataSplit().getSourceSnapshot()).isEqualTo("1");
                try (var sdk = Dataset.open(allocator, split.table().datasetUri(),
                        new ReadOptions.Builder().setVersion(Math.toIntExact(split.snapshot().version())).build())) {
                    assertRows(sdk, "label");
                }
            } finally {
                splitSource.close();
            }
            int afterBound = calls.get();
            var zero = new SplitPlanningBudget(System.nanoTime() + Duration.ofSeconds(10).toNanos(), 0);
            assertThatThrownBy(() -> manager.getBoundSplits(ConnectorTransactionHandle.empty(), session, metadata,
                    historical, DynamicFilter.ALL, Constraint.EMPTY, zero)).hasMessageContaining("stage slots left");
            assertThat(calls).hasValue(afterBound + 1);
            return historical;
        }
    }

    private static void requireSelectionParity(org.pangrova.connector.api.metadata.ConnectorMetadata metadata,
            ConnectorSession session, ConnectorReadSelection historical, ConnectorReadSelection latest) {
        metadata.validateReadBinding(session, historical);
        var historicalStats = historical.statistics();
        var legacy = new ConnectorReadSelection(historical.handle(), historical.declaration(),
                new TableStatistics(historicalStats.rowCount(), -1, -1, Map.of()),
                historical.state(), historical.snapshotId(), historical.sourceIdentity(),
                historical.schemaIdentity(), historical.statisticsVersion(), Optional.empty());
        metadata.validateReadBinding(session, legacy);
        var wrongCount = new ConnectorReadSelection(historical.handle(), historical.declaration(),
                new TableStatistics(historicalStats.rowCount(), -1, historicalStats.sourceWorkUnits() + 1, Map.of()),
                historical.state(), historical.snapshotId(), historical.sourceIdentity(),
                historical.schemaIdentity(), historical.statisticsVersion(), Optional.empty());
        assertThatThrownBy(() -> metadata.validateReadBinding(session, wrongCount))
                .hasMessageContaining("declaration differs");
        var wrongStats = new TableStatistics(historical.statistics().rowCount() + 1, -1, -1, Map.of());
        var inconsistent = new ConnectorReadSelection(historical.handle(), historical.declaration(),
                wrongStats, historical.state(), historical.snapshotId(), historical.sourceIdentity(),
                historical.schemaIdentity(), historical.statisticsVersion(), Optional.empty());
        assertThatThrownBy(() -> metadata.validateReadBinding(session, inconsistent))
                .hasMessageContaining("declaration differs");
        var wrongVersion = new ConnectorReadSelection(historical.handle(), historical.declaration(),
                historical.statistics(), historical.state(), latest.snapshotId(), historical.sourceIdentity(),
                historical.schemaIdentity(), latest.statisticsVersion(), Optional.empty());
        assertThatThrownBy(() -> metadata.validateReadBinding(session, wrongVersion))
                .hasMessageContaining("declaration differs");
    }

    private static byte[] catalogFixtureWire(SourceCatalogDeployment deployment) {
        return org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                .setCatalogName(deployment.catalog()).setConnectorProvider("lance")
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConfigurationFingerprint(org.pangrova.protocol.v2.Checksum.newBuilder()
                        .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(digest("fixture".getBytes(StandardCharsets.UTF_8)))))
                .build().toByteArray();
    }

    private static NativeDatasetScanPage sdkPage(RootAllocator allocator, AcceptedSourceSnapshot reference,
            byte[] catalog, OptionalLong after, int limit) {
        try (var sdk = Dataset.open(allocator, reference.datasetUri(),
                new ReadOptions.Builder().setVersion(Math.toIntExact(reference.version())).build())) {
            byte[] manifest = Files.readAllBytes(Path.of(reference.datasetUri()).resolve(reference.manifestRelativePath()));
            assertThat(digest(manifest)).containsExactly(reference.manifestSha256());
            var schema = digest(sdk.getSchema().serializeAsMessage());
            assertThat(schema).containsExactly(reference.schemaSha256());
            assertThat(sdk.version()).isEqualTo(reference.version());
            var fragments = sdk.getFragments().stream()
                    .sorted(java.util.Comparator.comparingInt(com.lancedb.lance.Fragment::getId)).toList();
            var remaining = fragments.stream().filter(fragment -> fragment.getId() > after.orElse(-1)).toList();
            var partitions = remaining.stream().limit(limit).map(fragment -> new NativeDatasetScanPage.Partition(
                    fragment.getId(), fragment.metadata().getPhysicalRows())).toList();
            var next = remaining.size() > partitions.size()
                    ? OptionalLong.of(partitions.get(partitions.size() - 1).id()) : OptionalLong.empty();
            return new NativeDatasetScanPage(sdk.version(), digest(manifest), schema, catalog, fragments.size(),
                    partitions, next);
        } catch (Exception failure) {
            throw new IllegalStateException("Actual SDK historical read failed", failure);
        }
    }

    private static void requireStoredIntent(DataSource source, SdkPair pair, long originalToken) throws Exception {
        try (var connection = source.getConnection(); var query = connection.createStatement();
                var row = query.executeQuery("SELECT * FROM managed_source_schema_evolution_intents")) {
            assertThat(row.next()).isTrue();
            assertThat(row.getString("execution_id")).isEqualTo(EXECUTION);
            assertThat(row.getBytes("base_manifest_sha256")).containsExactly(digest(pair.before().manifest()));
            assertThat(row.getBytes("base_schema_sha256")).containsExactly(pair.before().state().schemaSha256());
            assertThat(row.getBytes("base_payload_sha256")).containsExactly(digest(pair.before().state().payload()));
            assertThat(row.getLong("base_manifest_size")).isEqualTo(pair.before().manifest().length);
            assertThat(row.getString("base_naming_scheme")).isEqualTo("V2");
            assertThat(row.getString("base_revision_scope_sha256")).isEmpty();
            assertThat(row.getBytes("target_schema_sha256")).containsExactly(pair.after().state().schemaSha256());
            assertThat(row.getBytes("target_payload")).containsExactly(pair.after().state().payload());
            assertThat(row.getLong("base_version")).isEqualTo(1);
            assertThat(row.getLong("target_version")).isEqualTo(2);
            assertThat(row.getLong("base_revision")).isEqualTo(2);
            assertThat(row.getLong("target_revision")).isEqualTo(3);
            assertThat(row.getInt("field_id")).isEqualTo(pair.rename().fieldId());
            assertThat(row.getString("source_name")).isEqualTo("label");
            assertThat(row.getString("target_name")).isEqualTo("title");
            assertThat(row.getLong("row_count")).isEqualTo(3);
            assertThat(row.getLong("owner_token")).isEqualTo(originalToken);
            assertThat(row.next()).isFalse();
        }
    }

    private SdkPair sdkPair() throws Exception {
        return sdkPair(false);
    }

    private SdkPair sdkPair(boolean multipleFragments) throws Exception {
        var uri = warehouse.resolve("real-sdk.lance");
        var tableId = UUID.randomUUID().toString();
        try (var allocator = new RootAllocator(64L * 1024 * 1024);
                var sdk = createSdkDataset(allocator, uri, multipleFragments)) {
            assertThat(sdk.version()).isEqualTo(1);
            var initialManifests = manifests(uri);
            assertThat(initialManifests).hasSize(1);
            var before = observe(sdk, uri, tableId, initialManifests.get(0));
            var beforeFields = fieldEvidence(sdk);
            var beforeField = sdk.getLanceSchema().fields().get(1);
            assertThat(beforeField.getName()).isEqualTo("label");
            var files = fileDigests(sdk, uri);
            assertThat(files).isNotEmpty();
            sdk.alterColumns(List.of(new ColumnAlteration.Builder("label").rename("title").build()));
            assertThat(sdk.version()).isEqualTo(2);
            var afterManifest = manifests(uri).stream().filter(path -> !initialManifests.contains(path))
                    .findFirst().orElseThrow();
            try (var reopened = Dataset.open(allocator, uri.toString(), new ReadOptions.Builder().setVersion(2).build());
                    var historical = Dataset.open(allocator, uri.toString(), new ReadOptions.Builder().setVersion(1).build())) {
                var after = observe(reopened, uri, tableId, afterManifest);
                var renamed = reopened.getLanceSchema().fields().get(1);
                assertThat(renamed.getName()).isEqualTo("title");
                assertThat(renamed.getId()).isEqualTo(beforeField.getId());
                assertThat(renamed.getParentId()).isEqualTo(beforeField.getParentId());
                assertThat(renamed.getType()).isEqualTo(beforeField.getType());
                assertThat(fileDigests(reopened, uri)).isEqualTo(files);
                assertThat(reopened.getFragments().stream().map(fragment -> fragment.metadata()).toList())
                        .isEqualTo(historical.getFragments().stream().map(fragment -> fragment.metadata()).toList());
                assertThat(historical.getLanceSchema().fields().get(1).getName()).isEqualTo("label");
                assertThat(historical.countRows()).isEqualTo(3);
                assertThat(reopened.countRows()).isEqualTo(3);
                assertRows(historical, "label");
                assertRows(reopened, "title");
                assertThat(after.state().schemaSha256()).isNotEqualTo(before.state().schemaSha256());
                var rename = new SourceSchemaEvolutionIntent.RenameColumn(beforeField.getId(), "label", "title");
                LanceSchemaEvolutionCandidateProof.requireRenameLineage(rename, beforeFields, fieldEvidence(reopened));
                assertThatThrownBy(() -> LanceSchemaEvolutionCandidateProof.requireRenameLineage(
                        new SourceSchemaEvolutionIntent.RenameColumn(beforeField.getId(), "label", "other"),
                        beforeFields, fieldEvidence(reopened))).hasMessageContaining("retained field");
                return new SdkPair(before, after, rename);
            }
        }
    }

    /** Actual SDK scalar field type/nullability/metadata observations, not a production Native semantic codec. */
    private static List<FieldEvidence> fieldEvidence(Dataset sdk) {
        return sdk.getLanceSchema().fields().stream().map(field -> {
            assertThat(field.getChildren()).isEmpty();
            var independent = new Field("field", field.asArrowField().getFieldType(), List.of());
            return new FieldEvidence(field.getId(), field.getParentId(), field.getName(),
                    hex(digest(new Schema(List.of(independent)).serializeAsMessage())));
        }).toList();
    }

    private static void assertRows(Dataset sdk, String column) throws Exception {
        try (var rows = sdk.take(List.of(0L, 1L, 2L), List.of("id", column))) {
            assertThat(rows.loadNextBatch()).isTrue();
            var root = rows.getVectorSchemaRoot();
            assertThat(root.getRowCount()).isEqualTo(3);
            for (int i = 0; i < 3; i++) {
                assertThat(((IntVector) root.getVector("id")).get(i)).isEqualTo(i + 1);
                assertThat(((VarCharVector) root.getVector(column)).getObject(i).toString()).isEqualTo("record-" + i);
            }
            assertThat(rows.loadNextBatch()).isFalse();
        }
    }

    private static Dataset createSdkDataset(RootAllocator allocator, Path uri, boolean multipleFragments)
            throws Exception {
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true)),
                Field.nullable("label", new ArrowType.Utf8())));
        var buffer = new ByteArrayOutputStream();
        try (var root = VectorSchemaRoot.create(schema, allocator);
                var writer = new ArrowStreamWriter(root, null, buffer)) {
            root.allocateNew();
            for (int i = 0; i < 3; i++) {
                ((IntVector) root.getVector("id")).setSafe(i, i + 1);
                ((VarCharVector) root.getVector("label")).setSafe(i,
                        ("record-" + i).getBytes(StandardCharsets.UTF_8));
            }
            root.setRowCount(3);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        try (var reader = new ArrowStreamReader(new ByteArrayInputStream(buffer.toByteArray()), allocator);
                var stream = ArrowArrayStream.allocateNew(allocator)) {
            Data.exportArrayStream(allocator, reader, stream);
            var params = new WriteParams.Builder().withDataStorageVersion(WriteParams.LanceFileVersion.V2_0);
            if (multipleFragments) params.withMaxRowsPerFile(1).withMaxRowsPerGroup(1);
            return Dataset.create(allocator, stream, uri.toString(), params.build());
        }
    }

    private static Dataset createFileSdkDataset(RootAllocator allocator, Path uri) throws Exception {
        var schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true)),
                fileField("payload"), fileField("ordinary")));
        var buffer = new ByteArrayOutputStream();
        try (var root = VectorSchemaRoot.create(schema, allocator);
                var writer = new ArrowStreamWriter(root, null, buffer)) {
            root.allocateNew();
            ((IntVector) root.getVector("id")).setSafe(0, 1);
            ((StructVector) root.getVector("payload")).setNull(0);
            ((StructVector) root.getVector("ordinary")).setNull(0);
            root.setRowCount(1);
            writer.start();
            writer.writeBatch();
            writer.end();
        }
        try (var reader = new ArrowStreamReader(new ByteArrayInputStream(buffer.toByteArray()), allocator);
                var stream = ArrowArrayStream.allocateNew(allocator)) {
            Data.exportArrayStream(allocator, reader, stream);
            return Dataset.create(allocator, stream, uri.toString(), new WriteParams.Builder()
                    .withDataStorageVersion(WriteParams.LanceFileVersion.V2_0).build());
        }
    }

    private static Field fileField(String name) {
        return new Field(name, FieldType.nullable(ArrowType.Struct.INSTANCE), List.of(
                Field.nullable("uri", new ArrowType.Utf8()),
                Field.nullable("mime_type", new ArrowType.Utf8()),
                Field.nullable("size", new ArrowType.Int(64, true)),
                Field.nullable("checksum", new ArrowType.Utf8()),
                Field.nullable("created_at", new ArrowType.Timestamp(TimeUnit.MICROSECOND, null))));
    }

    private static Observed observe(Dataset sdk, Path uri, String tableId, Path manifest) throws Exception {
        return observe(sdk, uri, tableId, manifest, Map.of());
    }

    private static Observed observe(Dataset sdk, Path uri, String tableId, Path manifest,
            Map<String, String> properties) throws Exception {
        var ipc = sdk.getSchema().serializeAsMessage();
        var declaration = LanceFixtureSchema.metadata(TABLE, ipc);
        // The fixture is an independent actual SDK schema oracle, not the Native V1 fingerprint implementation.
        var handle = new LanceTableHandle(CATALOG, TENANT, TABLE, tableId, uri.toString(),
                declaration.typedColumns().stream().map(LanceColumn::from).toList(),
                properties, digest(ipc), sdk.version(), sdk.version() + 1, sdk.countRows());
        byte[] bytes = Files.readAllBytes(manifest);
        assertThat(bytes).isNotEmpty();
        return new Observed(LanceCatalogStore.state(handle), bytes);
    }

    private static List<Path> manifests(Path uri) throws Exception {
        try (var paths = Files.list(uri.resolve("_versions"))) {
            return paths.filter(path -> path.getFileName().toString().endsWith(".manifest")).sorted().toList();
        }
    }

    private static Map<String, String> fileDigests(Dataset sdk, Path uri) throws Exception {
        var result = new HashMap<String, String>();
        for (var fragment : sdk.getFragments()) {
            for (var file : fragment.metadata().getFiles()) {
                var path = uri.resolve("data").resolve(file.getPath());
                result.put(file.getPath(), hex(digest(Files.readAllBytes(path))));
            }
        }
        return Map.copyOf(result);
    }

    private SourceCatalogDeployment installHistoricalFixture(DataSource source, List<Observed> history) throws Exception {
        var deployment = new SourceCatalogDeployment(CATALOG, UUID.randomUUID().toString(), 1);
        var head = history.get(history.size() - 1).state();
        try (var connection = source.getConnection()) {
            try (var statement = connection.prepareStatement("""
                    INSERT INTO catalog_definitions(name,type,provider,state,properties,incarnation_id,revision)
                    VALUES (?,'CONNECTOR','lance','ACTIVE',?::jsonb,?,1)
                    """)) {
                statement.setString(1, CATALOG);
                statement.setString(2, LanceOutputHandleCodec.MAPPER.writeValueAsString(
                        Map.of("warehouse", warehouse.toString())));
                statement.setString(3, deployment.incarnation());
                statement.executeUpdate();
            }
            try (var statement = connection.prepareStatement("INSERT INTO managed_source_schemas VALUES (?,?,?,?)")) {
                statement.setString(1, CATALOG);
                statement.setString(2, deployment.incarnation());
                statement.setString(3, TENANT);
                statement.setString(4, TABLE.schema());
                statement.executeUpdate();
            }
            try (var statement = connection.prepareStatement("""
                    INSERT INTO managed_source_heads VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                    """)) {
                statement.setString(1, CATALOG);
                statement.setString(2, deployment.incarnation());
                statement.setString(3, TENANT);
                statement.setString(4, TABLE.schema());
                statement.setString(5, TABLE.table());
                statement.setString(6, head.tableId());
                statement.setString(7, head.datasetUri());
                statement.setLong(8, head.generation());
                statement.setLong(9, head.revision());
                statement.setLong(10, head.version());
                statement.setLong(11, head.rows());
                statement.setBytes(12, head.schemaSha256());
                statement.setBytes(13, head.payload());
                statement.executeUpdate();
            }
            for (var observation : history) {
                insertHistoricalSnapshot(connection, deployment, observation);
            }
        }
        return deployment;
    }

    private static void insertHistoricalSnapshot(Connection connection,
            SourceCatalogDeployment deployment, Observed observation) throws Exception {
        var state = observation.state();
        String fingerprint = hex(digest((state.tableId() + ":" + state.version()).getBytes(StandardCharsets.UTF_8)));
        String relative = "_pangrova/prepared/" + fingerprint + ".manifest";
        var path = Path.of(state.datasetUri()).resolve(relative);
        Files.createDirectories(path.getParent());
        Files.write(path, observation.manifest(), java.nio.file.StandardOpenOption.CREATE_NEW);
        // Real historical SDK manifest bytes, imported solely into the migration/read test fixture.
        // Do not create a new accepted target via the V189 intent or simulate a Native response.
        try (var statement = connection.prepareStatement("""
                INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                    catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                    base_version,state,manifest_relative_path,published_version,schema_sha256,manifest_sha256,
                    manifest_size,naming_scheme,row_count,payload,intent_owner_id,intent_owner_incarnation,intent_owner_token)
                VALUES (?,?,?, ?,1,?,?,?,?,?, ?,?,?,'ACCEPTED',?,?,?,?,?,'V2',?,?,'historical','fixture',1)
                """)) {
            int parameter = 1;
            statement.setString(parameter++, fingerprint);
            statement.setString(parameter++, "historical-" + state.version());
            statement.setString(parameter++, CATALOG);
            statement.setString(parameter++, deployment.incarnation());
            statement.setString(parameter++, TENANT);
            statement.setString(parameter++, TABLE.schema());
            statement.setString(parameter++, TABLE.table());
            statement.setString(parameter++, state.tableId());
            statement.setString(parameter++, state.datasetUri());
            statement.setLong(parameter++, state.generation());
            statement.setLong(parameter++, state.revision() - 1);
            statement.setLong(parameter++, state.version() - 1);
            statement.setString(parameter++, relative);
            statement.setLong(parameter++, state.version());
            statement.setBytes(parameter++, state.schemaSha256());
            statement.setBytes(parameter++, digest(observation.manifest()));
            statement.setLong(parameter++, observation.manifest().length);
            statement.setLong(parameter++, state.rows());
            statement.setBytes(parameter, state.payload());
            statement.executeUpdate();
        }
    }

    private static void installLegacyPendingFixture(DataSource source, SourceCatalogDeployment deployment,
            SourceTableState base) throws Exception {
        // A pre-upgrade unknown candidate row only: no producer call, manifest, acceptance or object deletion.
        String fingerprint = hex(digest("legacy-pending".getBytes(StandardCharsets.UTF_8)));
        try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                INSERT INTO managed_source_publications(fingerprint,execution_id,catalog_name,catalog_incarnation,
                    catalog_revision,tenant_id,schema_name,table_name,table_id,dataset_uri,generation,base_revision,
                    base_version,state,manifest_relative_path,published_version,schema_sha256,
                    intent_owner_id,intent_owner_incarnation,intent_owner_token)
                VALUES (?,'legacy-pending',?,?,1,?,?,?,?,?,?,?,?,'PREPARING',?,?,?,'historical','fixture',1)
                """)) {
            int parameter = 1;
            statement.setString(parameter++, fingerprint);
            statement.setString(parameter++, CATALOG);
            statement.setString(parameter++, deployment.incarnation());
            statement.setString(parameter++, TENANT);
            statement.setString(parameter++, TABLE.schema());
            statement.setString(parameter++, TABLE.table());
            statement.setString(parameter++, base.tableId());
            statement.setString(parameter++, base.datasetUri());
            statement.setLong(parameter++, base.generation());
            statement.setLong(parameter++, base.revision());
            statement.setLong(parameter++, base.version());
            statement.setString(parameter++, "_pangrova/prepared/" + fingerprint + ".manifest");
            statement.setLong(parameter++, base.version() + 1);
            statement.setBytes(parameter, base.schemaSha256());
            statement.executeUpdate();
        }
    }

    private static Authority authority(DataSource source, SourceCatalogDeployment deployment) {
        var anchors = new JdbcExecutionAnchorStore(source);
        var owner = new AtomicReference<>(anchors.tryAcquire(EXECUTION, "coordinator", "process-1", LEASE).orElseThrow());
        var catalog = new JdbcManagedSourceCatalog(source, deployment, ignored -> owner.get(),
                new JdbcExecutionTransactionFence(), new CurrentModelAuthority() {
                    @Override public List<ModelSnapshot> observe(Connection c, String principal, Set<String> names) {
                        throw new AssertionError();
                    }
                    @Override public void requireCurrent(Connection c, String principal, List<ModelSnapshot> expected) {
                        throw new AssertionError();
                    }
                }, (connection, principal, scope) -> { throw new AssertionError(); });
        return new Authority(catalog, anchors, owner);
    }

    private static ConnectorSession session() {
        return new ConnectorSession() {
            @Override public String getUser() { return "fixture"; }
            @Override public Optional<String> getCatalog() { return Optional.of(CATALOG); }
            @Override public Optional<String> getSchema() { return Optional.of(TABLE.schema()); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", TENANT); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        };
    }

    private static byte[] digest(byte[] bytes) { return Sha256Digests.sha256().digest(bytes); }
    private static String hex(byte[] bytes) { return HexFormat.of().formatHex(bytes); }

    private record Observed(SourceTableState state, byte[] manifest) {
        Observed { manifest = manifest.clone(); }
        @Override public byte[] manifest() { return manifest.clone(); }
    }

    private record SdkPair(Observed before, Observed after, SourceSchemaEvolutionIntent.RenameColumn rename) { }

    private record Authority(JdbcManagedSourceCatalog catalog, JdbcExecutionAnchorStore anchors,
            AtomicReference<ExecutionAnchor> owner) { }
}
