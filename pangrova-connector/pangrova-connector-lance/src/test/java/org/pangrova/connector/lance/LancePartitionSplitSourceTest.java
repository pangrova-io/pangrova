package org.pangrova.connector.lance;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage.Partition;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.connector.lance.LanceScanTestSupport.control;

/** Pure page contract tests; the independent managed SDK fixture exercises actual persisted manifests. */
class LancePartitionSplitSourceTest {
    private static final byte[] MANIFEST = java.util.HexFormat.of().parseHex("aa".repeat(32));
    private static final byte[] SCHEMA = java.util.HexFormat.of().parseHex("bb".repeat(32));
    private static final byte[] CATALOG = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setConnectorProvider("lance").setCatalogIncarnationId("deployment")
            .setCatalogRevision(1).setConfigurationFingerprint(org.pangrova.protocol.checksum.ProtocolChecksums
                    .sha256(new byte[] {1})).build().toByteArray();
    private static final String MEMBERSHIP = "c".repeat(64);
    private static final String URI = "/warehouse/table.lance";
    private static final AcceptedSourceSnapshot SNAPSHOT = new AcceptedSourceSnapshot(
            new SourceCatalogDeployment("lake", "deployment", 1), "tenant", "table-id", 1, URI, 7,
            "_pangrova/prepared/" + MEMBERSHIP + ".manifest", MANIFEST, SCHEMA, 32, "V2", MEMBERSHIP, 1);

    @Test
    void exactlyCoversHistoricalPhysicalRowsAndSparsePartitionIdsWithBoundedPages() {
        var pages = new ArrayDeque<>(List.of(page(3, OptionalLong.of(4), new Partition(4, 2)),
                page(3, OptionalLong.empty(), new Partition(17, 0), new Partition(92, 3))));
        var calls = new ArrayList<OptionalLong>();
        var source = new LancePartitionSplitSource(table(5), session(), Optional.of(control((snapshot, after, limit) -> {
            assertThat(snapshot).isSameAs(SNAPSHOT);
            assertThat(limit).isBetween(1, 2);
            calls.add(after);
            return pages.removeFirst();
        })), SNAPSHOT);
        try {
            assertThat(source.getNextBatch(1)).singleElement().satisfies(split ->
                    assertThat(((LanceDataSplit) split).partition().id()).isEqualTo(4));
            assertThat(source.isFinished()).isFalse();
            assertThat(source.getNextBatch(2)).map(split -> ((LanceDataSplit) split).partition().id())
                    .containsExactly(17L, 92L);
            assertThat(source.isFinished()).isTrue();
            assertThat(source.getNextBatch(2)).isEmpty();
        } finally {
            source.close();
        }
        assertThat(calls).containsExactly(OptionalLong.empty(), OptionalLong.of(4));
    }

    @Test
    void continuationUsesTheSameStageBudgetAsItsAlreadyObservedFirstPage() {
        var budget = org.pangrova.connector.api.metadata.SplitPlanningBudget.standard();
        var first = new LanceSnapshotResolver.Selection(table(3), Optional.of(SNAPSHOT),
                Optional.of(page(2, OptionalLong.of(4), new Partition(4, 1))));
        var source = new LancePartitionSplitSource(first, session(),
                Optional.of(LanceScanTestSupport.controlWithBudget((snapshot, after, limit, stage) -> {
                    assertThat(stage).isSameAs(budget);
                    assertThat(stage.encodedMetadata()).isSameAs(budget.encodedMetadata());
                    assertThat(after).isEqualTo(OptionalLong.of(4));
                    return page(2, OptionalLong.empty(), new Partition(17, 2));
                })), budget);
        try {
            assertThat(source.getNextBatch(1)).hasSize(1);
            assertThat(source.getNextBatch(1)).hasSize(1);
            assertThat(source.isFinished()).isTrue();
        } finally {
            source.close();
        }
    }

    @Test
    void heldOssContinuationKeepsItsOriginalCursorAndMetadataBudget() {
        var original = table(3);
        String root = "oss://bucket/warehouse/table";
        var oss = new LanceTableHandle(original.catalog(), original.tenantId(), original.table(), original.tableId(),
                root, original.columns(), original.properties(), original.schemaFence(), original.version(),
                original.revision(), original.rowCount());
        var accepted = new AcceptedSourceSnapshot(SNAPSHOT.deployment(), SNAPSHOT.tenant(), SNAPSHOT.tableId(), 1,
                root, SNAPSHOT.version(), SNAPSHOT.manifestRelativePath(), SNAPSHOT.manifestSha256(),
                SNAPSHOT.schemaSha256(), SNAPSHOT.manifestSize(), SNAPSHOT.namingScheme(), MEMBERSHIP, 1,
                "d".repeat(64));
        var budget = org.pangrova.connector.api.metadata.SplitPlanningBudget.standard();
        var first = new LanceSnapshotResolver.Selection(oss, Optional.of(accepted),
                Optional.of(page(2, OptionalLong.of(4), new Partition(4, 1))));
        var worker = new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker(
                "worker-one", "domain-one", "incarnation-one", "e".repeat(64));
        var calls = new ArrayList<OptionalLong>();
        var cursor = new org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedPartitionCursor() {
            @Override public org.pangrova.connector.api.metadata.NativeDatasetControlPlane.RetainedReadWorker
                    worker() { return worker; }

            @Override public NativeDatasetScanPage page(OptionalLong after, int pageSize,
                    org.pangrova.connector.api.metadata.SplitPlanningBudget supplied) {
                assertThat(supplied).isSameAs(budget);
                assertThat(pageSize).isEqualTo(1);
                calls.add(after);
                return LancePartitionSplitSourceTest.page(2, OptionalLong.empty(), new Partition(17, 2));
            }
        };
        var source = new LancePartitionSplitSource(first, session(), cursor, budget);
        try {
            assertThat(source.getNextBatch(1)).hasSize(1);
            assertThat(calls).isEmpty();
            assertThat(source.getNextBatch(1)).hasSize(1);
            assertThat(source.isFinished()).isTrue();
        } finally {
            source.close();
        }
        assertThat(calls).containsExactly(OptionalLong.of(4));
    }

    @Test
    void manifestVisibleCountsValidateAcceptedCardinalityWithoutShrinkingPhysicalSplitBounds() {
        var first = page(3, OptionalLong.of(4), new Partition(4, 8, OptionalLong.of(3)));
        LanceSnapshotResolver.requireFirstPage(table(5), first);
        var selection = new LanceSnapshotResolver.Selection(table(5), Optional.of(SNAPSHOT), Optional.of(first));
        var source = new LancePartitionSplitSource(selection, session(),
                Optional.of(control((snapshot, after, size) -> {
                    assertThat(after).isEqualTo(OptionalLong.of(4));
                    return page(3, OptionalLong.empty(),
                            new Partition(17, 4, OptionalLong.of(2)), new Partition(92, 9, OptionalLong.of(0)));
                })), org.pangrova.connector.api.metadata.SplitPlanningBudget.standard());
        try {
            assertThat(source.getNextBatch(1)).singleElement().satisfies(split ->
                    assertPhysicalSplitRows((LanceDataSplit) split, 8));
            assertThat(source.getNextBatch(2)).map(split -> physicalSplitRows((LanceDataSplit) split))
                    .containsExactly(4L, 9L);
            assertThat(source.isFinished()).isTrue();
        } finally {
            source.close();
        }
    }

    @Test
    void sqlPrunesInvisiblePartitionsOnlyAfterValidatingTheEntirePhysicalCursor() {
        var pages = new ArrayDeque<>(List.of(
                page(3, OptionalLong.of(4), new Partition(4, 8, OptionalLong.of(0))),
                page(3, OptionalLong.empty(), new Partition(17, 5, OptionalLong.of(2)),
                        new Partition(92, 9, OptionalLong.of(0)))));
        var calls = new ArrayList<OptionalLong>();
        var physical = new LancePartitionSplitSource(table(2), session(), Optional.of(control(
                (snapshot, after, limit) -> {
                    calls.add(after);
                    return pages.removeFirst();
                })), SNAPSHOT);
        var query = new LanceSplitManager.QuerySplits(physical);
        try {
            assertThat(query.getNextBatch(1)).isEmpty();
            assertThat(query.isFinished()).isFalse();
            assertThat(query.getNextBatch(2)).singleElement().satisfies(split -> {
                var selected = (LanceDataSplit) split;
                assertThat(selected.partition().id()).isEqualTo(17);
                assertPhysicalSplitRows(selected, 5);
            });
            assertThat(query.isFinished()).isTrue();
            assertThat(calls).containsExactly(OptionalLong.empty(), OptionalLong.of(4));
        } finally {
            query.close();
        }
    }

    @Test
    void sqlPreservesUnknownVisibilityAndRefusesToHideMissingAcceptedRows() {
        var physical = new LancePartitionSplitSource(table(3), session(), Optional.of(control(
                (snapshot, after, limit) -> page(2, OptionalLong.empty(), new Partition(4, 0),
                        new Partition(92, 3)))), SNAPSHOT);
        var query = new LanceSplitManager.QuerySplits(physical);
        try {
            assertThat(query.getNextBatch(2)).singleElement().satisfies(split ->
                    assertPhysicalSplitRows((LanceDataSplit) split, 3));
        } finally {
            query.close();
        }
        var missing = new LanceSplitManager.QuerySplits(new LancePartitionSplitSource(table(1), session(),
                Optional.of(control((snapshot, after, limit) -> page(1, OptionalLong.empty(),
                        new Partition(17, 5, OptionalLong.of(0))))), SNAPSHOT));
        try {
            assertThatThrownBy(() -> missing.getNextBatch(1)).hasMessageContaining("omit accepted visible rows");
            assertThatThrownBy(() -> missing.getNextBatch(1)).hasMessageContaining("previously failed");
        } finally {
            missing.close();
        }
    }

    @Test
    void terminalProbeRequiresExactVisibleRowsOrConservativePhysicalCoverage() {
        LanceSnapshotResolver.requireFirstPage(table(2),
                page(1, OptionalLong.empty(), new Partition(4, 7, OptionalLong.of(2))));
        assertThatThrownBy(() -> LanceSnapshotResolver.requireFirstPage(table(2),
                page(1, OptionalLong.empty(), new Partition(4, 7)))).hasMessageContaining("accepted physical rows");
        assertThatThrownBy(() -> LanceSnapshotResolver.requireFirstPage(table(2),
                page(1, OptionalLong.empty(), new Partition(4, 7, OptionalLong.of(1)))))
                .hasMessageContaining("accepted visible rows");
        reject(2, 1, page(1, OptionalLong.empty(), new Partition(4, 7)), "physical row count");
    }

    @Test
    void exactVisibleCoverageCannotMixMissingEvidenceOrOmitLogicalRows() {
        reject(3, 2, page(2, OptionalLong.empty(), new Partition(4, 5, OptionalLong.of(2)),
                new Partition(17, 1)), "visibility evidence changed");
        reject(3, 2, page(2, OptionalLong.empty(), new Partition(4, 5, OptionalLong.of(2)),
                new Partition(17, 4, OptionalLong.of(0))), "omit accepted visible rows");
        reject(3, 2, page(2, OptionalLong.empty(), new Partition(4, 5, OptionalLong.of(2)),
                new Partition(17, 4, OptionalLong.of(2))), "visible row count");

        var pages = new ArrayDeque<>(List.of(page(2, OptionalLong.of(4), new Partition(4, 5, OptionalLong.of(2))),
                page(2, OptionalLong.empty(), new Partition(17, 1))));
        var source = new LancePartitionSplitSource(table(3), session(),
                Optional.of(control((snapshot, after, size) -> pages.removeFirst())), SNAPSHOT);
        try {
            assertThat(source.getNextBatch(1)).hasSize(1);
            assertThatThrownBy(() -> source.getNextBatch(1)).hasMessageContaining("visibility evidence changed");
        } finally {
            source.close();
        }
        assertThatThrownBy(() -> new Partition(4, 5, OptionalLong.of(6)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void alreadyObservedSinglePartitionNeedsNoSecondNativeProbe() {
        var selection = new LanceSnapshotResolver.Selection(table(5), Optional.of(SNAPSHOT),
                Optional.of(page(1, OptionalLong.empty(), new Partition(17, 5))));
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var source = new LancePartitionSplitSource(selection, session(),
                Optional.of(control((snapshot, after, limit) -> {
                    calls.incrementAndGet();
                    throw new AssertionError("The terminal first page was already observed");
                })), org.pangrova.connector.api.metadata.SplitPlanningBudget.standard());
        try {
            assertThat(source.getNextBatch(256)).singleElement().satisfies(split ->
                    assertThat(((LanceDataSplit) split).partition().id()).isEqualTo(17));
            assertThat(source.isFinished()).isTrue();
            assertThat(source.getNextBatch(1)).isEmpty();
            assertThat(calls).hasValue(0);
        } finally {
            source.close();
        }
    }

    @Test
    void alreadyObservedFirstPartitionContinuesFromItsExactCursor() {
        var selection = new LanceSnapshotResolver.Selection(table(5), Optional.of(SNAPSHOT),
                Optional.of(page(3, OptionalLong.of(4), new Partition(4, 2))));
        var calls = new ArrayList<OptionalLong>();
        var source = new LancePartitionSplitSource(selection, session(),
                Optional.of(control((snapshot, after, limit) -> {
                    assertThat(snapshot).isSameAs(SNAPSHOT);
                    assertThat(limit).isEqualTo(2);
                    calls.add(after);
                    return page(3, OptionalLong.empty(), new Partition(17, 0), new Partition(92, 3));
                })), org.pangrova.connector.api.metadata.SplitPlanningBudget.standard());
        try {
            assertThat(source.getNextBatch(256)).map(split -> ((LanceDataSplit) split).partition().id())
                    .containsExactly(4L);
            assertThat(calls).isEmpty();
            assertThat(source.isFinished()).isFalse();
            assertThat(source.getNextBatch(2)).map(split -> ((LanceDataSplit) split).partition().id())
                    .containsExactly(17L, 92L);
            assertThat(source.isFinished()).isTrue();
            assertThat(calls).containsExactly(OptionalLong.of(4));
        } finally {
            source.close();
        }
    }

    @Test
    void observedEmptyPublishedSnapshotDoesNotRequestAnotherPage() {
        var selection = new LanceSnapshotResolver.Selection(table(0), Optional.of(SNAPSHOT),
                Optional.of(page(0, OptionalLong.empty())));
        var source = new LancePartitionSplitSource(selection, session(),
                Optional.of(control((snapshot, after, limit) -> {
                    throw new AssertionError("The empty accepted snapshot was already observed");
                })), org.pangrova.connector.api.metadata.SplitPlanningBudget.standard());
        try {
            assertThat(source.getNextBatch(256)).isEmpty();
            assertThat(source.isFinished()).isTrue();
        } finally {
            source.close();
        }
    }

    @Test
    void aRetainedProbeStillUsesTheCurrentPlanningBudget() {
        var selection = new LanceSnapshotResolver.Selection(table(5), Optional.of(SNAPSHOT),
                Optional.of(page(1, OptionalLong.empty(), new Partition(17, 5))));
        var budget = org.pangrova.connector.api.metadata.SplitPlanningBudget.standard()
                .forSource(0, org.pangrova.connector.api.enums.FileGranularity.WHOLE_OBJECT);
        var source = new LancePartitionSplitSource(selection, session(),
                Optional.of(control((snapshot, after, limit) -> {
                    throw new AssertionError("A prefetched page needs no second Native probe");
                })), budget);
        try {
            assertThatThrownBy(() -> source.getNextBatch(1)).hasMessageContaining("stage slots left");
            assertThatThrownBy(() -> source.getNextBatch(1)).hasMessageContaining("previously failed");
        } finally {
            source.close();
        }
    }

    @Test
    void finalRowsCannotBeOmittedAndFailedPageCannotBeRetriedAsSuccess() {
        var pages = new ArrayDeque<>(List.of(page(2, OptionalLong.of(4), new Partition(4, 2)),
                page(2, OptionalLong.empty(), new Partition(17, 2)),
                page(2, OptionalLong.empty(), new Partition(17, 3))));
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var source = new LancePartitionSplitSource(table(5), session(), Optional.of(control((snapshot, after, limit) -> {
            calls.incrementAndGet();
            return pages.removeFirst();
        })), SNAPSHOT);
        try {
            assertThat(source.getNextBatch(1)).hasSize(1);
            assertThatThrownBy(() -> source.getNextBatch(1)).hasMessageContaining("omit accepted physical rows");
            assertThat(source.isFinished()).isFalse();
            assertThatThrownBy(() -> source.getNextBatch(1)).hasMessageContaining("previously failed");
            assertThat(calls).hasValue(2);
        } finally {
            source.close();
        }
    }

    @Test
    void exceedsPhysicalCountOrDescriptorBoundOrExhaustedContinuationFailsBeforeDelivery() {
        reject(5, 2, page(2, OptionalLong.empty(), new Partition(4, 4), new Partition(17, 3)), "physical row count");
        reject(Long.MAX_VALUE, 2, page(2, OptionalLong.empty(), new Partition(4, Long.MAX_VALUE),
                new Partition(17, 1)), "physical row count");
        reject(5, 1, page(2, OptionalLong.empty(), new Partition(4, 2), new Partition(17, 3)), "descriptor bound");
        reject(5, 2, page(2, OptionalLong.of(17), new Partition(4, 2), new Partition(17, 3)), "manifest partitions");
    }

    @Test
    void exactObservationCountCannotDriftBetweenProbeAndFirstPage() {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var source = new LancePartitionSplitSource(table(5), session(), Optional.of(control((snapshot, after, size) -> {
            calls.incrementAndGet();
            return page(1, OptionalLong.empty(), new Partition(4, 5));
        })), SNAPSHOT, org.pangrova.connector.api.metadata.SplitPlanningBudget.standard(), 2);
        try {
            assertThatThrownBy(() -> source.getNextBatch(2)).hasMessageContaining("bound source observation");
            assertThatThrownBy(() -> source.getNextBatch(2)).hasMessageContaining("previously failed");
            assertThat(calls).hasValue(1);
        } finally {
            source.close();
        }
    }

    private static void assertPhysicalSplitRows(LanceDataSplit split, long expected) {
        assertThat(split.partition().physicalRows()).isEqualTo(expected);
        assertThat(physicalSplitRows(split)).isEqualTo(expected);
    }

    private static long physicalSplitRows(LanceDataSplit split) {
        return org.pangrova.protocol.source.DataSplitProtoCodec.fileDetail(split.toDataSplit())
                .getScanPartition().getPhysicalRows();
    }

    private static void reject(long rows, int limit, NativeDatasetScanPage page, String reason) {
        var source = new LancePartitionSplitSource(table(rows), session(),
                Optional.of(control((snapshot, after, size) -> page)), SNAPSHOT);
        try {
            assertThatThrownBy(() -> source.getNextBatch(limit)).hasMessageContaining(reason);
            assertThatThrownBy(() -> source.getNextBatch(limit)).hasMessageContaining("previously failed");
        } finally {
            source.close();
        }
    }

    private static NativeDatasetScanPage page(long total, OptionalLong next, Partition... partitions) {
        return new NativeDatasetScanPage(7, MANIFEST, SCHEMA, CATALOG, total, List.of(partitions), next);
    }

    private static LanceTableHandle table(long rows) {
        var column = new LanceColumn("id", PangrovaType.BIGINT,
                PangrovaTypeConverter.toType(PangrovaType.BIGINT).getTypeSignature());
        return new LanceTableHandle("lake", "tenant", new SchemaTableName("db", "records"), "table-id", URI,
                List.of(column), Map.of(), SCHEMA, 7, 8, rows);
    }

    static ConnectorSession session() {
        return new ConnectorSession() {
            @Override public String getUser() { return "reader"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
            @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
                return Optional.empty();
            }
        };
    }

}
