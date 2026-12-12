package org.pangrova.connector.lance;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import org.apache.arrow.memory.RootAllocator;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.NativeWritePreparation;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.enums.FileColumnStorageMode;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.lance.LanceHistoricalReadTestData.SdkPair;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;
import org.pangrova.types.enums.PangrovaType;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.CATALOG;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.EXECUTION;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.LEASE;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.TABLE;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.TENANT;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.assertRows;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.authority;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.catalogFixtureWire;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.digest;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.fileHistory;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.hex;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.installLegacyPendingFixture;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.sdkPage;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.session;

/** Real independent SDK historical manifest fixtures; no V189 target is prepared or accepted by this test. */
class LancePublishedSchemaEvolutionAuthorityTest {
    @TempDir Path warehouse;

    private LanceHistoricalReadTestData testData() {
        return new LanceHistoricalReadTestData(warehouse);
    }

    @Test
    void nullableAdditionPlansExactLogicalTargetFromActualSdkSchemaWithoutPublishing() throws Exception {
        verifyNullableDeclaration(MigratedPostgres.create(), warehouse);
    }

    static void verifyNullableDeclaration(DataSource source, Path warehouse) throws Exception {
        var data = new LanceHistoricalReadTestData(warehouse);
        var pair = data.sdkNullablePair();
        var deployment = data.installHistoricalFixture(source, List.of(pair.before()));
        var fixture = authority(source, deployment);
        var store = new LanceCatalogStore(fixture.catalog());
        var accepted = store.loadSnapshot(store.load(CATALOG, TENANT, TABLE));
        var column = new ConnectorTableMetadata.Column("quality", PangrovaType.BIGINT);
        var intent = LanceSchemaEvolutionPlan.nullableAdditionIntent(EXECUTION, accepted, column, pair.fieldId(),
                pair.base(), pair.target());
        assertThat(intent.target().payload()).containsExactly(pair.after().state().payload());
        assertThat(intent.target().schemaSha256()).containsExactly(pair.after().state().schemaSha256());
        var addition = (SourceSchemaEvolutionIntent.AddNullableColumn) intent.change();
        var field = org.apache.arrow.vector.types.pojo.Schema.deserializeMessage(
                java.nio.ByteBuffer.wrap(addition.arrowFieldSchema())).getFields().get(0);
        assertThat(field).isEqualTo(org.apache.arrow.vector.types.pojo.Field.nullable("quality",
                new org.apache.arrow.vector.types.pojo.ArrowType.Int(64, true)));
        assertThat(store.reopenSchemaEvolutionIntent(EXECUTION, accepted)).isEmpty();
        store.recordSchemaEvolutionIntent(intent);
        var original = fixture.owner().get();
        assertThat(fixture.anchors().yield(original)).isTrue();
        fixture.owner().set(fixture.anchors().tryAcquire(EXECUTION, "recovery", "process-2", LEASE).orElseThrow());
        var reopenedStore = new LanceCatalogStore(fixture.catalog());
        var current = reopenedStore.loadSnapshot(reopenedStore.load(CATALOG, TENANT, TABLE));
        var recovered = reopenedStore.reopenSchemaEvolutionIntent(EXECUTION, current).orElseThrow();
        // No new Native observation and no nominated ID are needed to reopen this exact original proposal.
        var same = LanceSchemaEvolutionPlan.requireRecoveredNullableAddition(recovered, current, column,
                OptionalInt.empty());
        assertThat(same.fieldAllocationId()).isEqualTo(intent.fieldAllocationId());
        assertThat(same.change()).isEqualTo(addition);
        assertThat(same.target().payload()).containsExactly(intent.target().payload());
        assertThat(same.target().schemaSha256()).containsExactly(intent.target().schemaSha256());
        verifyRecoveredNullableDispatch(warehouse, reopenedStore, current, same);
        assertThat(fixture.catalog().load(intent.base().table().key()).orElseThrow().version()).isOne();
        try (var connection = source.getConnection(); var query = connection.prepareStatement("""
                SELECT field_id,field_arrow_schema,field_allocation_id FROM managed_source_mutation_intents
                WHERE execution_id=?
                """)) {
            query.setString(1, EXECUTION);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getInt(1)).isEqualTo(pair.fieldId());
                assertThat(row.getBytes(2)).containsExactly(addition.arrowFieldSchema());
                assertThat(row.getString(3)).isEqualTo(intent.fieldAllocationId());
                assertThat(row.next()).isFalse();
            }
        }
    }

    /** The real SDK target and durable recovered field proposal cross the existing private port unchanged. */
    private static void verifyRecoveredNullableDispatch(Path warehouse, LanceCatalogStore store,
            LanceCatalogStore.Snapshot current, SourceSchemaEvolutionIntent recovered) {
        var query = new AdmittedFixtureSession();
        var scope = digest("fixture-original-authorization".getBytes(StandardCharsets.UTF_8));
        var dispatched = new AtomicInteger();
        var control = new NativeDatasetControlPlane() {
            @Override public byte[] schemaFingerprint(ConnectorSession session,
                    List<ConnectorTableMetadata.Column> columns) {
                throw new AssertionError("Recovered proposal must not observe another schema");
            }

            @Override public NativeDatasetScanPage scanPartitions(ConnectorSession session,
                    AcceptedSourceSnapshot snapshot, OptionalLong after, int pageSize, SplitPlanningBudget budget) {
                throw new AssertionError("Recovered proposal must not enumerate partitions");
            }

            @Override public void cleanupSourceObjects(ConnectorSession session,
                    SourcePublicationReservation reservation) {
                throw new AssertionError("Recovered proposal must not use ordinary write cleanup");
            }

            @Override public NativeWritePreparation prepareWrite(ConnectorSession session,
                    ConnectorOutputTableHandle output, List<byte[]> fragments, DistributedWriteCommitContext context,
                    SourcePublicationReservation reservation) {
                throw new AssertionError("Recovered proposal must not use ordinary write preparation");
            }

            @Override public SourceSnapshot publishSchemaEvolution(ConnectorSession session,
                    SourceSchemaEvolutionIntent actual, byte[] originalAuthorizationScope) {
                assertThat(session).isSameAs(query);
                assertThat(query.operations).hasValue(1);
                assertThat(actual.executionId()).isEqualTo(EXECUTION);
                assertThat(actual.change()).isEqualTo(recovered.change());
                assertThat(actual.fieldAllocationId()).isEqualTo(recovered.fieldAllocationId());
                assertThat(actual.target().payload()).containsExactly(recovered.target().payload());
                assertThat(actual.target().schemaSha256()).containsExactly(recovered.target().schemaSha256());
                assertThat(actual.base().reference().manifestSha256())
                        .containsExactly(recovered.base().reference().manifestSha256());
                assertThat(originalAuthorizationScope).containsExactly(scope);
                dispatched.incrementAndGet();
                // This connector-port fixture returns an actual accepted base as a sentinel.
                // The existing Coordinator performs the independent Native publication; no new target is accepted here.
                return recovered.base();
            }
        };
        var metadata = new LanceMetadata(CATALOG, warehouse.toString(), () -> store, Optional.of(control));
        var result = metadata.publishQualifiedSchemaChange(query, current.table(), recovered.change(), scope);
        assertThat(result).isSameAs(recovered.base());
        assertThat(dispatched).hasValue(1);
        query.requireDrained();
    }

    private static final class AdmittedFixtureSession implements ConnectorSession, ConnectorQueryAuthority {
        private final AtomicInteger operations = new AtomicInteger();

        @Override public String getUser() { return "fixture"; }
        @Override public Optional<String> getCatalog() { return Optional.of(CATALOG); }
        @Override public Optional<String> getSchema() { return Optional.of(TABLE.schema()); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", TENANT); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(this); }
        @Override public String queryId() { return EXECUTION; }
        @Override public boolean isClosed() { return false; }
        @Override public void requireDrained() { assertThat(operations).hasValue(0); }

        @Override public ConnectorQueryOperation enterOperation() {
            assertThat(operations.incrementAndGet()).isOne();
            return () -> assertThat(operations.decrementAndGet()).isZero();
        }
    }

    @Test
    void actualHistoricalFileDeclarationUsesAcceptedSelectedSchemaWithoutReadingDataFiles() throws Exception {
        var source = MigratedPostgres.create();
        var uri = warehouse.resolve("file-declaration.lance");
        var history = fileHistory(uri);
        var deployment = testData().installHistoricalFixture(source, history);
        var fixture = authority(source, deployment);
        var catalog = catalogFixtureWire(deployment);
        // No row payload exists at these original fixture paths during metadata observations.
        // The temporary local data directory is restored even if the proof fails.
        Path data = uri.resolve("data");
        Path held = warehouse.resolve("held-data");
        Files.move(data, held);
        try (var allocator = new RootAllocator(64L * 1024 * 1024)) {
            var calls = new AtomicInteger();
            var control = LanceScanTestSupport.control((reference, after, limit) -> {
                calls.incrementAndGet();
                return sdkPage(allocator, reference, catalog, after, limit);
            });
            var connector = new LanceConnector(CATALOG, warehouse.toString(), Map.of(),
                    Optional.of(control), Optional.of(fixture.catalog()));
            var session = session();
            var metadata = connector.getMetadata(session);
            var live = metadata.getTableHandle(session, TABLE);
            assertThat(metadata.getFileColumnDeclarations(session, live)).containsExactly(
                    new FileColumnDeclaration("attachment", FileColumnStorageMode.MANAGED));
            assertThat(metadata.getFileColumnDeclarations(session, live.withTimeTravelSnapshot("1"))).containsExactly(
                    new FileColumnDeclaration("payload", FileColumnStorageMode.MANAGED));
            assertThat(calls.get()).isEqualTo(2);
        } finally {
            Files.move(held, data);
        }
    }

    @Test
    void v188UpgradeRetainsExactRenameIntentWithoutPublishingTarget() throws Exception {
        var source = SharedPostgres.isolatedDataSource();
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("188").load().migrate();
        var pair = testData().sdkPair();
        var deployment = testData().installHistoricalFixture(source, List.of(pair.before()));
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
                    "UPDATE managed_source_mutation_intents SET target_name='other'"))
                    .hasMessageContaining("immutable");
            // PostgreSQL checks the original preparation FK before firing the truncate trigger.
            assertThatThrownBy(() -> statement.execute("TRUNCATE managed_source_mutation_intents"))
                    .hasMessageContaining("foreign key constraint")
                    .hasMessageContaining("managed_source_mutation_preparations");
            try (var trigger = statement.executeQuery("""
                    SELECT pg_get_triggerdef(oid) FROM pg_trigger
                    WHERE tgrelid='managed_source_mutation_intents'::regclass
                      AND tgname='retain_managed_source_schema_evolution_intent_truncate'
                      AND tgenabled='O' AND NOT tgisinternal
                    """)) {
                assertThat(trigger.next()).isTrue();
                assertThat(trigger.getString(1)).contains("BEFORE TRUNCATE",
                        "retain_managed_source_schema_evolution_intent()");
                assertThat(trigger.next()).isFalse();
            }
        }
        assertThat(fixture.catalog().snapshot(pair.before().state()).reference().manifestSha256())
                .containsExactly(digest(pair.before().manifest()));
    }

    @Test
    void exactHistoricalDefinitionDoesNotUseCurrentRenameSchema() throws Exception {
        var source = MigratedPostgres.create();
        var pair = testData().sdkPair();
        // Import both genuine previous SDK versions as an isolated historical-read fixture.
        // Neither is a V189 publication. The new intent path cannot advance this head.
        var deployment = testData().installHistoricalFixture(source, List.of(pair.before(), pair.after()));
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
                var row = query.executeQuery("SELECT count(*) FROM managed_source_mutation_intents")) {
            assertThat(row.next()).isTrue();
            assertThat(row.getLong(1)).isZero();
        }
    }

    @Test
    void boundReaderUsesOneExactHistoricalObservationAndPhysicalProjection() throws Exception {
        verifyBoundRead(MigratedPostgres.create());
    }

    /** Runs the same independent SDK fixture against an already migrated test database. */
    ConnectorReadSelection verifyBoundRead(DataSource source) throws Exception {
        var pair = testData().sdkPair(true);
        var deployment = testData().installHistoricalFixture(source, List.of(pair.before(), pair.after()));
        var fixture = authority(source, deployment);
        var catalog = catalogFixtureWire(deployment);
        var calls = new AtomicInteger();
        try (var allocator = new RootAllocator(64L * 1024 * 1024)) {
            // Independent actual Java SDK oracle. These are imported historical fixture manifests,
            // not a qualification of the production Rust FFI or a new publication route.
            var control = LanceScanTestSupport.control((reference, after, limit) -> {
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
                var firstPage = splitSource.getNextBatch(32);
                assertThat(firstPage).hasSize(1);
                assertThat(calls).hasValue(before + 1);
                assertThat(splitSource.isFinished()).isFalse();
                var remaining = splitSource.getNextBatch(32);
                assertThat(remaining).hasSize(2);
                var splits = java.util.stream.Stream.concat(firstPage.stream(), remaining.stream()).toList();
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

    private static void requireStoredIntent(DataSource source, SdkPair pair, long originalToken) throws Exception {
        try (var connection = source.getConnection(); var query = connection.createStatement();
                var row = query.executeQuery("SELECT * FROM managed_source_mutation_intents")) {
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

}
