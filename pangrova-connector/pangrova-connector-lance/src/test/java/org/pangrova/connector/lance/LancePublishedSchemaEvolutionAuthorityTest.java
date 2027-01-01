package org.pangrova.connector.lance;

import com.lancedb.lance.Dataset;
import com.lancedb.lance.ReadOptions;
import org.apache.arrow.memory.RootAllocator;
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
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.CATALOG;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.EXECUTION;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.TABLE;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.TENANT;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.assertRows;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.catalogFixtureWire;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.digest;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.fileHistory;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.hex;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.sdkPage;
import static org.pangrova.connector.lance.LanceHistoricalReadTestData.session;

/** Real historical SDK manifests and publication checks for supported schema changes. */
class LancePublishedSchemaEvolutionAuthorityTest {
    @TempDir Path warehouse;

    private LanceHistoricalReadTestData testData() {
        return new LanceHistoricalReadTestData(warehouse);
    }

    @Test
    void nullableAdditionPlansExactLogicalTargetFromActualSdkSchemaWithoutPublishing() throws Exception {
        var data = new LanceHistoricalReadTestData(warehouse);
        var pair = data.sdkNullablePair();
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                CATALOG, java.util.UUID.randomUUID().toString(), 1);
        var fixture = LanceHistoricalReadFixture.readOnly(deployment, List.of(pair.before()));
        var store = new LanceCatalogStore(fixture);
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
        var same = LanceSchemaEvolutionPlan.requireRecoveredNullableAddition(intent, accepted, column,
                OptionalInt.empty());
        assertThat(same.fieldAllocationId()).isEqualTo(intent.fieldAllocationId());
        assertThat(same.change()).isEqualTo(addition);
        assertThat(same.target().payload()).containsExactly(intent.target().payload());
        assertThat(same.target().schemaSha256()).containsExactly(intent.target().schemaSha256());
        verifyRecoveredNullableDispatch(same);
        assertThat(fixture.load(intent.base().table().key()).orElseThrow().version()).isOne();
    }

    /** Dispatch the recovered proposal through the SQL publication gate and reject an unchanged head. */
    private static void verifyRecoveredNullableDispatch(SourceSchemaEvolutionIntent recovered) {
        var query = new AdmittedFixtureSession();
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

            @Override public SourceSnapshot publishSchemaAlter(ConnectorSession session,
                    SourceSchemaEvolutionIntent actual, java.util.Set<String> originalColumns) {
                assertThat(session).isSameAs(query);
                assertThat(query.operations).hasValue(1);
                assertThat(actual.executionId()).isEqualTo(EXECUTION);
                assertThat(actual.change()).isEqualTo(recovered.change());
                assertThat(actual.fieldAllocationId()).isEqualTo(recovered.fieldAllocationId());
                assertThat(actual.target().payload()).containsExactly(recovered.target().payload());
                assertThat(actual.target().schemaSha256()).containsExactly(recovered.target().schemaSha256());
                assertThat(actual.base().reference().manifestSha256())
                        .containsExactly(recovered.base().reference().manifestSha256());
                assertThat(originalColumns).containsExactlyInAnyOrder("id", "label");
                dispatched.incrementAndGet();
                // This connector-port fixture returns an actual accepted base as a sentinel.
                // The existing Coordinator performs the independent Native publication; no new target is accepted here.
                return recovered.base();
            }
        };
        try (var ignored = query.enterOperation()) {
            assertThatThrownBy(() -> LancePublishedSchemaAlter.publish(query, control, recovered))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("exact accepted target");
        }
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
        var uri = warehouse.resolve("file-declaration.lance");
        var history = fileHistory(uri);
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                CATALOG, java.util.UUID.randomUUID().toString(), 1);
        var fixture = LanceHistoricalReadFixture.readOnly(deployment, history);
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
                    Optional.of(control), Optional.of(fixture));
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
    void localSdkSchemaRenameCannotSupplyAnExactPublicationProof() throws Exception {
        var pair = testData().sdkPair();
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                CATALOG, java.util.UUID.randomUUID().toString(), 1);
        var fixture = LanceHistoricalReadFixture.readOnly(deployment, List.of(pair.before()));
        var base = fixture.snapshot(pair.before().state());
        assertThat(base.reference().manifestSha256()).containsExactly(digest(pair.before().manifest()));
        var store = new LanceCatalogStore(fixture);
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
        assertThatThrownBy(() -> fixture.snapshot(pair.after().state()))
                .hasMessageContaining("Selected source differs");
    }

    @Test
    void exactHistoricalDefinitionDoesNotUseCurrentRenameSchema() throws Exception {
        var pair = testData().sdkPair();
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                CATALOG, java.util.UUID.randomUUID().toString(), 1);
        var fixture = LanceHistoricalReadFixture.readOnly(deployment, List.of(pair.before(), pair.after()));
        var first = fixture.snapshot(pair.before().state());
        assertThat(first.reference().manifestSha256()).containsExactly(digest(pair.before().manifest()));
        assertThat(first.table().schemaSha256()).containsExactly(pair.before().state().schemaSha256());
        assertThat(first.table().payload()).containsExactly(pair.before().state().payload());
        var metadata = new LanceMetadata(CATALOG, warehouse.toString(),
                () -> new LanceCatalogStore(fixture), Optional.empty());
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
    }

    @Test
    void boundReaderUsesOneExactHistoricalObservationAndPhysicalProjection() throws Exception {
        verifyBoundRead();
    }

    ConnectorReadSelection verifyBoundRead() throws Exception {
        var pair = testData().sdkPair(true);
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                CATALOG, java.util.UUID.randomUUID().toString(), 1);
        var fixture = LanceHistoricalReadFixture.readOnly(deployment, List.of(pair.before(), pair.after()));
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
                    Optional.of(control), Optional.of(fixture));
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
}
