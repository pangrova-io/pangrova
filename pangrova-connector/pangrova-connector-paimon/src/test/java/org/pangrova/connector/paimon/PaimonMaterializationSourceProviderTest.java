package org.pangrova.connector.paimon;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Set;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.enums.MaterializationSourceFailureReason;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.enums.ChangeSetMode;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.MaterializationCapabilities;
import org.pangrova.connector.api.exception.MaterializationSourceException;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.paimon.handle.PaimonSplit;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;

class PaimonMaterializationSourceProviderTest {

    private static final String POLICY = "policy:test";
    private static final SourceRef SOURCE = new SourceRef("paimon", "lake", "db", "items");

    @TempDir
    Path warehouse;

    @Test
    void ownedSdkReaderReturnsTheSelectedPhysicalRowWidth() throws Exception {
        try (var catalog = catalog(); var registry = new PaimonSplitRegistry()) {
            createTable(catalog, true);
            commit(catalog, 1);
            var session = new ReadSession();
            registry.beginQuery(session);
            var table = catalog.getTable(Identifier.create("db", "items"));
            var splits = table.newReadBuilder().newScan().plan().splits();
            assertThat(splits).isNotEmpty();
            var values = new java.util.ArrayList<String>();
            for (var split : splits) {
                try (var lease = registry.claim(session, registry.register(session, table, split))) {
                    var opened = lease.openReader(new int[]{1});
                    assertThat(opened.rowType().getFieldNames()).containsExactly("value");
                    org.apache.paimon.reader.RecordReader.RecordIterator<
                            org.apache.paimon.data.InternalRow> batch;
                    while ((batch = opened.reader().readBatch()) != null) {
                        try {
                            org.apache.paimon.data.InternalRow row;
                            while ((row = batch.next()) != null) {
                                assertThat(row.getFieldCount()).isOne();
                                values.add(row.getString(0).toString());
                            }
                        } finally {
                            batch.releaseBatch();
                        }
                    }
                }
            }
            assertThat(values).containsExactly("val-1");
            session.closed = true;
            registry.releaseQuery(session);
        }
    }

    @Test
    void pinsAreOwnerScopedAndSurviveCatalogRestart() throws Exception {
        try (Catalog catalog = catalog()) {
            createTable(catalog, false);
            commit(catalog, 1);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            SourceSnapshotRef observed = describe(provider, catalog);
            PinnedSource first = provider.pin(SOURCE, "t1", observed, "attempt-1");
            PinnedSource second = provider.pin(SOURCE, "t1", observed, "attempt-2");
            assertThat(first.snapshot().snapshotToken())
                    .isEqualTo(second.snapshot().snapshotToken());

            provider.unpin(first);
            provider.unpin(first);
            assertThat(holds(catalog)).hasSize(1);
        }
        try (Catalog reopened = catalog()) {
            assertThat(holds(reopened)).hasSize(1);
            var provider = new PaimonMaterializationSourceProvider("lake", reopened);
            SourceSnapshotRef observed = provider.describe(SOURCE, "t1", "1", POLICY);
            PinnedSource pin = provider.pin(SOURCE, "t1", observed, "attempt-2");
            provider.unpin(pin);
            assertThat(holds(reopened)).isEmpty();
        }
    }

    @Test
    void emptyTableCannotBePinned() throws Exception {
        try (Catalog catalog = catalog()) {
            createTable(catalog, false);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            assertThatThrownBy(() -> provider.describe(SOURCE, "t1", "1", POLICY))
                    .isInstanceOf(MaterializationSourceException.class)
                    .extracting(failure -> ((MaterializationSourceException) failure).reason())
                    .isEqualTo(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE);
            assertThatThrownBy(() -> provider.pin(SOURCE, "t1",
                    new SourceSnapshotRef("paimon", "1", "schema", POLICY,
                            java.time.Instant.now(), true), "attempt-1"))
                    .isInstanceOf(MaterializationSourceException.class)
                    .extracting(failure -> ((MaterializationSourceException) failure).reason())
                    .isEqualTo(MaterializationSourceFailureReason.SNAPSHOT_UNAVAILABLE);
        }
    }

    @Test
    void provesAppendOnlyIntervalAndRejectsUnsupportedModes() throws Exception {
        try (Catalog catalog = catalog()) {
            createTable(catalog, false);
            commit(catalog, 1);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            PinnedSource from = provider.pin(SOURCE, "t1", describe(provider, catalog), "attempt-1");
            commit(catalog, 2);
            PinnedSource to = provider.pin(SOURCE, "t1", describe(provider, catalog), "attempt-2");

            ChangeSetPlan plan = provider.changeSet(from, to, ChangeSetMode.APPEND_ONLY);
            ChangeProof proof = provider.verify(from, to, plan);
            assertThat(proof.complete()).isTrue();
            proof.requireComplete();

            assertThatThrownBy(() ->
                    provider.changeSet(from, to, ChangeSetMode.PARTITION_REPLACE))
                    .isInstanceOf(MaterializationSourceException.class)
                    .extracting(failure -> ((MaterializationSourceException) failure).reason())
                    .isEqualTo(MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED);
        }
    }

    @Test
    void oneOrdinaryAttemptHoldsBothImmutableEndpointsAcrossCatalogReopen() throws Exception {
        String owner = java.util.UUID.randomUUID().toString();
        PinnedSource before;
        PinnedSource target;
        ChangeSetPlan plan;
        List<String> originalTags;
        OrdinarySourceHoldObserver.Selection beforeSelection;
        OrdinarySourceHoldObserver.Selection targetSelection;
        OrdinarySourceHoldObserver.Acquisition beforeAcquired;
        OrdinarySourceHoldObserver.Acquisition targetAcquired;
        try (Catalog catalog = catalog()) {
            createTable(catalog, false);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            var observer = provider.ordinaryHoldObserver().orElseThrow();
            commit(catalog, 1);
            var beforeDescription = describe(provider, catalog);
            beforeSelection = observer.select(new PinnedSource("t1", SOURCE, beforeDescription, owner));
            assertThat(holds(catalog)).isEmpty();
            before = provider.pin(SOURCE, "t1", beforeDescription, owner);
            beforeAcquired = observer.acquireObservation(beforeSelection);
            commit(catalog, 2);
            var targetDescription = describe(provider, catalog);
            targetSelection = observer.select(new PinnedSource("t1", SOURCE, targetDescription, owner));
            assertThat(holds(catalog)).hasSize(1);
            target = provider.pin(SOURCE, "t1", targetDescription, owner);
            targetAcquired = observer.acquireObservation(targetSelection);
            assertThat(beforeAcquired.observed()).isEqualTo(beforeSelection);
            assertThat(targetAcquired.observed()).isEqualTo(targetSelection);
            assertThat(beforeSelection.sourceIdentity()).isNotEqualTo(targetSelection.sourceIdentity());
            assertThat(beforeSelection.holderReference()).isNotEqualTo(targetSelection.holderReference());
            assertThat(beforeSelection.tableUuid()).isEqualTo(targetSelection.tableUuid());
            assertThat(beforeSelection.tableLocation()).isEqualTo(targetSelection.tableLocation());
            assertThat(before.pinOwner()).isEqualTo(target.pinOwner()).isEqualTo(owner);
            assertThat(before.snapshot().snapshotToken()).isNotEqualTo(target.snapshot().snapshotToken());
            plan = provider.changeSet(before, target, ChangeSetMode.APPEND_ONLY);
            assertThat(provider.verify(before, target, plan).complete()).isTrue();
            originalTags = holds(catalog);
            assertThat(originalTags).hasSize(2);
        }
        try (Catalog reopened = catalog()) {
            var provider = new PaimonMaterializationSourceProvider("lake", reopened);
            var table = (FileStoreTable) reopened.getTable(Identifier.create("db", "items"));
            assertThat(holds(reopened)).containsExactlyInAnyOrderElementsOf(originalTags);
            var observer = provider.ordinaryHoldObserver().orElseThrow();
            assertThat(observer.acquireObservation(beforeSelection).observed()).isEqualTo(beforeAcquired.observed());
            assertThat(observer.acquireObservation(targetSelection).observed()).isEqualTo(targetAcquired.observed());
            assertThat(table.tagManager().tags().keySet()).extracting(snapshot -> Long.toString(snapshot.id()))
                    .containsExactlyInAnyOrder(before.snapshot().snapshotToken(), target.snapshot().snapshotToken());
            assertThat(provider.verify(before, target, plan).complete()).isTrue();
            assertThat(rows(table.copy(Map.of("scan.snapshot-id", before.snapshot().snapshotToken()))))
                    .containsExactly(new Row(1L, "val-1"));
            assertThat(rows(table.copy(Map.of("scan.snapshot-id", target.snapshot().snapshotToken()))))
                    .containsExactlyInAnyOrder(new Row(1L, "val-1"), new Row(2L, "val-2"));
            assertThatThrownBy(() -> observer.observeRelease(beforeSelection))
                    .isInstanceOf(MaterializationSourceException.class)
                    .hasMessageContaining("still present");
            provider.unpin(before);
            provider.unpin(target);
            assertThat(observer.observeRelease(beforeSelection).observed()).isEqualTo(beforeSelection);
            assertThat(observer.observeRelease(targetSelection).observed()).isEqualTo(targetSelection);
            assertThat(holds(reopened)).isEmpty();
        }
    }

    @Test
    void exactAppendProofReadsEachOrdinarySnapshotOnceThenReobservesOnlyEndpoints() throws Exception {
        var io = new SnapshotReadIo();
        try (var catalog = new FileSystemCatalog(io, new org.apache.paimon.fs.Path(warehouse.toString()))) {
            createTable(catalog, false);
            commit(catalog, 1);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            var first = exactSelection(catalog);
            var from = provider.pin(SOURCE, "t1", provider.describeExactSelected(SOURCE, "t1", first, POLICY),
                    "interval-before");
            for (long value = 2; value <= 4; value++) commit(catalog, value);
            var last = exactSelection(catalog);
            var to = provider.pin(SOURCE, "t1", provider.describeExactSelected(SOURCE, "t1", last, POLICY),
                    "interval-target");
            var table = (FileStoreTable) catalog.getTable(Identifier.create("db", "items"));
            var manager = table.snapshotManager();
            long start = first.snapshotId().orElseThrow();
            long end = last.snapshotId().orElseThrow();
            assertThat(end - start).isEqualTo(3);
            for (long id = start; id <= end; id++) io.snapshotPaths.add(manager.snapshotPath(id));
            var plan = provider.changeSet(from, to, ChangeSetMode.APPEND_ONLY);
            assertThat(io.existenceProbes).isZero();
            assertThat(io.opens).hasSize(4).allSatisfy((path, count) -> assertThat(count).isOne());

            io.opens.clear();
            assertThat(provider.verify(from, to, plan).complete()).isTrue();
            assertThat(io.existenceProbes).isZero();
            assertThat(io.opens).containsExactlyInAnyOrderEntriesOf(Map.of(
                    manager.snapshotPath(start), 2, manager.snapshotPath(start + 1), 1,
                    manager.snapshotPath(start + 2), 1, manager.snapshotPath(end), 2));
            var values = new java.util.ArrayList<>(rows(table.copy(Map.of("scan.snapshot-id", Long.toString(start)))));
            values.addAll(rows(table.copyWithoutTimeTravel(Map.of("scan.mode", "incremental", "incremental-between",
                    start + "," + end))));
            assertThat(values).containsExactlyInAnyOrder(new Row(1L, "val-1"), new Row(2L, "val-2"),
                    new Row(3L, "val-3"), new Row(4L, "val-4"));
            provider.unpin(from);
            provider.unpin(to);
        }
    }

    private static final class SnapshotReadIo extends LocalFileIO {
        private final Set<org.apache.paimon.fs.Path> snapshotPaths = new HashSet<>();
        private final Map<org.apache.paimon.fs.Path, Integer> opens = new HashMap<>();
        private int existenceProbes;

        @Override public boolean exists(org.apache.paimon.fs.Path path) throws IOException {
            if (snapshotPaths.contains(path)) existenceProbes++;
            return super.exists(path);
        }

        @Override public SeekableInputStream newInputStream(org.apache.paimon.fs.Path path) throws IOException {
            if (snapshotPaths.contains(path)) opens.merge(path, 1, Integer::sum);
            return super.newInputStream(path);
        }
    }

    @Test
    void verifiesOrderedRetainedIntervalsAndRequiresReplanningLegacyProofs() throws Exception {
        try (Catalog catalog = catalog()) {
            createTable(catalog, false);
            commit(catalog, 1);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            var from = provider.pin(SOURCE, "t1", describe(provider, catalog), "attempt-1");
            commit(catalog, 2);
            var to = provider.pin(SOURCE, "t1", describe(provider, catalog), "attempt-2");
            var plan = provider.changeSet(from, to, ChangeSetMode.APPEND_ONLY);
            assertThat(provider.verify(from, to, plan).complete()).isTrue();
            assertThat(provider.verify(to, to, provider.changeSet(to, to, ChangeSetMode.APPEND_ONLY)).complete()).isTrue();
            var table = (FileStoreTable) catalog.getTable(Identifier.create("db", "items"));
            var baseRows = new java.util.ArrayList<>(rows(table.copy(Map.of(
                    "scan.snapshot-id", from.snapshot().snapshotToken()))));
            baseRows.addAll(rows(table.copyWithoutTimeTravel(Map.of("scan.mode", "incremental",
                    "incremental-between", from.snapshot().snapshotToken() + "," + to.snapshot().snapshotToken()))));
            assertThat(baseRows).containsExactlyInAnyOrderElementsOf(rows(table.copy(Map.of(
                    "scan.snapshot-id", to.snapshot().snapshotToken()))));
            assertThat(baseRows).containsExactlyInAnyOrder(new Row(1L, "val-1"), new Row(2L, "val-2"));
            assertThatThrownBy(() -> provider.changeSet(to, from, ChangeSetMode.APPEND_ONLY))
                    .isInstanceOf(MaterializationSourceException.class)
                    .extracting(failure -> ((MaterializationSourceException) failure).reason())
                    .isEqualTo(MaterializationSourceFailureReason.PROOF_INCOMPLETE);
            String legacy = org.pangrova.common.crypto.Sha256Digests.sha256Hex("paimon-change-set-v1|"
                    + SOURCE.canonicalName() + "|1|2|APPEND_ONLY");
            var old = new ChangeSetPlan(SOURCE, from.snapshot(), to.snapshot(), ChangeSetMode.APPEND_ONLY,
                    legacy, java.time.Instant.now(), List.of());
            assertThat(provider.verify(from, to, old).complete()).isFalse();
            provider.unpin(from);
            assertThatThrownBy(() -> provider.verify(from, to, plan))
                    .isInstanceOf(MaterializationSourceException.class);
            assertThatThrownBy(() -> provider.changeSet(from, to, ChangeSetMode.APPEND_ONLY))
                    .isInstanceOf(MaterializationSourceException.class)
                    .extracting(failure -> ((MaterializationSourceException) failure).reason())
                    .isEqualTo(MaterializationSourceFailureReason.PIN_UNSUPPORTED);
        }
    }

    @Test
    void exactSelectedIdentityRetainsThePhysicalSnapshotAndCanVerifyAppend() throws Exception {
        try (Catalog catalog = catalog()) {
            createTable(catalog, false);
            commit(catalog, 1);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            var beforeRead = exactSelection(catalog);
            var before = provider.describeExactSelected(SOURCE, "t1", beforeRead, POLICY);
            assertThat(provider.recognizesExactReadToken(before)).isTrue();
            assertThat(provider.recognizesExactReadToken(describe(provider, catalog))).isFalse();
            assertThat(provider.describe(SOURCE, "t1", before.snapshotToken(), POLICY).snapshotToken())
                    .isEqualTo(before.snapshotToken());
            var from = provider.pin(SOURCE, "t1", before, "exact-before");
            var peer = provider.pin(SOURCE, "t1", before, "exact-peer");
            commit(catalog, 2);
            var target = provider.describeExactSelected(SOURCE, "t1", exactSelection(catalog), POLICY);
            assertThat(target.snapshotToken()).isNotEqualTo(before.snapshotToken());
            assertThat(target.hasSameShape(before)).isTrue();
            var to = provider.pin(SOURCE, "t1", target, "exact-target");
            try (Catalog reopened = catalog()) {
                var recovered = new PaimonMaterializationSourceProvider("lake", reopened);
                var retained = recovered.resolveExactSnapshot(from);
                assertThat(retained.snapshotId()).isEqualTo(beforeRead.snapshotId());
                assertThat(retained.sourceIdentity()).isEqualTo(beforeRead.sourceIdentity());
                var table = (FileStoreTable) org.pangrova.connector.paimon.handle.PaimonTableIdentity
                        .loadPhysical(reopened, "db", "items");
                assertThat(holds(reopened)).hasSize(3);
                for (String tag : holds(reopened)) {
                    assertThat(table.tagManager().get(tag)).isPresent().get()
                            .extracting(org.apache.paimon.tag.Tag::getTagTimeRetained).isNull();
                }
            }
            var plan = provider.changeSet(from, to, ChangeSetMode.APPEND_ONLY);
            assertThat(provider.verify(from, to, plan).complete()).isTrue();
            provider.unpin(from);
            provider.unpin(to);
            // Physical current source identity remains readable without claiming the removed hold exists.
            assertThat(provider.describe(SOURCE, "t1", before.snapshotToken(), POLICY).snapshotToken())
                    .isEqualTo(before.snapshotToken());
            assertThatThrownBy(() -> provider.verify(from, to, plan))
                    .isInstanceOf(MaterializationSourceException.class);
            assertThatThrownBy(() -> provider.resolveExactSnapshot(from))
                    .isInstanceOf(MaterializationSourceException.class);
            assertThat(provider.resolveExactSnapshot(peer).sourceIdentity()).isEqualTo(beforeRead.sourceIdentity());
            provider.unpin(peer);
            assertThat(holds(catalog)).isEmpty();
        }
    }

    @Test
    void exactTagBackedBaseCanReproveTheRemainingOrdinaryAppendDelta() throws Exception {
        verifyAppendDeltaAfterBaseSnapshotExpiry(this::catalog);
    }

    static void verifyAppendDeltaAfterBaseSnapshotExpiry(Supplier<Catalog> catalogs) throws Exception {
        PinnedSource from;
        PinnedSource to;
        ChangeSetPlan planned;
        try (Catalog catalog = catalogs.get()) {
            createTable(catalog, false);
            commit(catalog, 1);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            from = provider.pin(SOURCE, "t1",
                    provider.describeExactSelected(SOURCE, "t1", exactSelection(catalog), POLICY), "tag-append-base");
            commit(catalog, 2);
            commit(catalog, 3);
            to = provider.pin(SOURCE, "t1",
                    provider.describeExactSelected(SOURCE, "t1", exactSelection(catalog), POLICY), "tag-append-target");
            planned = provider.changeSet(from, to, ChangeSetMode.APPEND_ONLY);
            assertThat(provider.verify(from, to, planned).complete()).isTrue();
            var table = (FileStoreTable) catalog.getTable(Identifier.create("db", "items"));
            assertThat(table.newExpireSnapshots().config(ExpireConfig.builder()
                    .snapshotRetainMin(2).snapshotRetainMax(2).snapshotMaxDeletes(100).build()).expire())
                    .isOne();
            table.snapshotManager().invalidateCache();
            assertThat(table.snapshotManager().snapshotExists(1)).isFalse();
        }
        try (Catalog catalog = catalogs.get()) {
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            assertThat(provider.verify(from, to, planned).complete()).isTrue();
            assertThat(provider.changeSet(from, to, ChangeSetMode.APPEND_ONLY).planFingerprint())
                    .isEqualTo(planned.planFingerprint());
            var table = (FileStoreTable) catalog.getTable(Identifier.create("db", "items"));
            var baseline = new java.util.ArrayList<>(
                    readThroughConnector(catalog, provider.resolveExactSnapshot(from)));
            var target = table.snapshotManager().snapshot(3);
            var incremental = table.copyWithoutTimeTravel(Map.of(
                    "scan.mode", "incremental", "incremental-between", "1,3"));
            var session = new ReadSession();
            var planner = new PaimonScanBudget(SplitPlanningBudget.standard(), session::isClosed,
                    session::enterOperation, PaimonScanBudget.MAX_METADATA_CANDIDATES);
            var splits = planner.plan(incremental, null, target);
            session.requireDrained();
            assertThat(splits).isNotEmpty();
            var delta = new java.util.ArrayList<Row>();
            var builder = incremental.newReadBuilder();
            try (var iterator = builder.newRead().createReader(splits).toCloseableIterator()) {
                while (iterator.hasNext()) {
                    var row = iterator.next();
                    delta.add(new Row(row.getLong(0), row.getString(1).toString()));
                }
            }
            assertThat(delta).containsExactlyInAnyOrder(new Row(2, "val-2"), new Row(3, "val-3"));
            baseline.addAll(delta);
            assertThat(baseline).containsExactlyInAnyOrderElementsOf(rows(table.copy(Map.of("scan.snapshot-id", "3"))));
            provider.unpin(from);
            provider.unpin(to);
            assertThat(holds(catalog)).isEmpty();
        }
    }

    @Test
    void expiredSnapshotTagCanBeReleasedAfterCatalogRestart() throws Exception {
        verifyReleaseAfterSnapshotExpiry(this::catalog);
    }

    /** Real SDK expiration and tagged original retention, shared with the JDBC catalog integration. */
    static void verifyReleaseAfterSnapshotExpiry(Supplier<Catalog> catalogs) throws Exception {
        PinnedSource original;
        PinnedSource peer;
        String originalTag;
        String peerTag;
        String originalIdentity;
        try (Catalog catalog = catalogs.get()) {
            createTable(catalog, false);
            commit(catalog, 1);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            var selected = exactSelection(catalog);
            long oldSnapshot = selected.snapshotId().orElseThrow();
            originalIdentity = selected.sourceIdentity();
            var observed = provider.describeExactSelected(SOURCE, "t1", selected, POLICY);
            original = provider.pin(SOURCE, "t1", observed, "expired-release");
            assertThat(holds(catalog)).hasSize(1);
            originalTag = holds(catalog).get(0);
            peer = provider.pin(SOURCE, "t1", observed, "peer-retention");
            peerTag = holds(catalog).stream().filter(tag -> !tag.equals(originalTag)).findFirst().orElseThrow();
            commit(catalog, 2);
            commit(catalog, 3);
            var table = (FileStoreTable) catalog.getTable(Identifier.create("db", "items"));
            assertThat(table.newExpireSnapshots().config(ExpireConfig.builder()
                    .snapshotRetainMin(1).snapshotRetainMax(1).snapshotMaxDeletes(100).build()).expire())
                    .isEqualTo(2);
            table.snapshotManager().invalidateCache();
            assertThat(table.snapshotManager().snapshotExists(oldSnapshot)).isFalse();
            assertThat(holds(catalog)).containsExactlyInAnyOrder(originalTag, peerTag);
            assertThat(rows(table.copy(Map.of(CoreOptions.SCAN_TAG_NAME.key(), originalTag))))
                    .containsExactly(new Row(1, "val-1"));
        }
        try (Catalog reopened = catalogs.get()) {
            var provider = new PaimonMaterializationSourceProvider("lake", reopened);
            var originalReplay = provider.pin(original.source(), original.tenant(),
                    original.snapshot(), original.pinOwner());
            assertThat(originalReplay).isEqualTo(original);
            assertThat(holds(reopened)).containsExactlyInAnyOrder(originalTag, peerTag);
            var retained = provider.resolveExactSnapshot(originalReplay);
            assertThat(retained.snapshotId()).hasValue(1L);
            assertThat(retained.sourceIdentity()).isEqualTo(originalIdentity);
            assertThat(((PaimonTableHandle) retained.handle()).retainedTag()).isPresent();
            assertThat(readThroughConnector(reopened, retained)).containsExactly(new Row(1, "val-1"));
            provider.unpin(original);
            provider.unpin(original);
            assertThat(holds(reopened)).containsExactly(peerTag);
            var table = (FileStoreTable) reopened.getTable(Identifier.create("db", "items"));
            assertThat(rows(table.copy(Map.of(CoreOptions.SCAN_TAG_NAME.key(), peerTag))))
                    .containsExactly(new Row(1, "val-1"));
            var peerRead = provider.resolveExactSnapshot(peer);
            assertThat(peerRead.sourceIdentity()).isEqualTo(retained.sourceIdentity());
            assertThat(readThroughConnector(reopened, peerRead)).containsExactly(new Row(1, "val-1"));
            provider.unpin(peer);
            provider.unpin(peer);
            assertThat(holds(reopened)).isEmpty();
            assertThat(rows(table)).containsExactlyInAnyOrder(
                    new Row(1, "val-1"), new Row(2, "val-2"), new Row(3, "val-3"));
        }
    }

    @Test
    void exactRetainedReadRejectsSchemaAdvance() throws Exception {
        try (Catalog catalog = catalog()) {
            createTable(catalog, false);
            commit(catalog, 1);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            var observed = provider.describeExactSelected(SOURCE, "t1", exactSelection(catalog), POLICY);
            var held = provider.pin(SOURCE, "t1", observed, "schema-test");
            catalog.alterTable(Identifier.create("db", "items"), List.of(SchemaChange.addColumn("later",
                    DataTypes.STRING())), false);
            assertThatThrownBy(() -> provider.resolveExactSnapshot(held))
                    .isInstanceOf(MaterializationSourceException.class);
            provider.unpin(held);
            assertThat(holds(catalog)).isEmpty();
        }
    }

    @Test
    void finiteRetentionTagCannotServeAnExactLongLivedRead() throws Exception {
        try (Catalog catalog = catalog()) {
            createTable(catalog, false);
            commit(catalog, 1);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            var selected = exactSelection(catalog);
            var observed = provider.describeExactSelected(SOURCE, "t1", selected, POLICY);
            var held = provider.pin(SOURCE, "t1", observed, "finite-test");
            var table = (FileStoreTable) org.pangrova.connector.paimon.handle.PaimonTableIdentity
                    .loadPhysical(catalog, "db", "items");
            String tag = holds(catalog).get(0);
            // This fixture owns the tag and deliberately requests an ordinary finite retention duration.
            table.replaceTag(tag, selected.snapshotId().orElseThrow(), java.time.Duration.ofDays(1));
            assertThatThrownBy(() -> provider.resolveExactSnapshot(held))
                    .isInstanceOf(MaterializationSourceException.class)
                    .extracting(failure -> ((MaterializationSourceException) failure).reason())
                    .isEqualTo(MaterializationSourceFailureReason.PIN_UNSUPPORTED);
            provider.unpin(held);
            assertThat(holds(catalog)).isEmpty();
        }
    }

    private static org.pangrova.connector.api.metadata.table.ConnectorReadSelection exactSelection(Catalog catalog)
            throws Catalog.TableNotExistException {
        var table = org.pangrova.connector.paimon.handle.PaimonTableIdentity.loadPhysical(catalog, "db", "items");
        return PaimonReadBinder.bind(catalog,
                org.pangrova.connector.paimon.handle.PaimonTableHandleFactory.fromTable("db", "items", table));
    }

    @Test
    void shapeEvolutionRequiresNewPlanEvenWhenSnapshotsRemainRetained() throws Exception {
        try (Catalog catalog = catalog()) {
            createTable(catalog, false);
            commit(catalog, 1);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            var from = provider.pin(SOURCE, "t1", describe(provider, catalog), "attempt-1");
            commit(catalog, 2);
            var to = provider.pin(SOURCE, "t1", describe(provider, catalog), "attempt-2");
            var plan = provider.changeSet(from, to, ChangeSetMode.APPEND_ONLY);
            assertThat(provider.verify(from, to, plan).complete()).isTrue();
            catalog.alterTable(Identifier.create("db", "items"), SchemaChange.addColumn("extra", DataTypes.STRING()), false);
            assertThat(provider.verify(from, to, plan).complete()).isFalse();
            assertThatThrownBy(() -> provider.changeSet(from, to, ChangeSetMode.APPEND_ONLY))
                    .isInstanceOf(MaterializationSourceException.class)
                    .extracting(failure -> ((MaterializationSourceException) failure).reason())
                    .isEqualTo(MaterializationSourceFailureReason.SHAPE_MISMATCH);
        }
    }

    @Test
    void physicalIdentityChangesRequireNewProofWhenSnapshotNumbersAreReused() throws Exception {
        try (Catalog catalog = catalog()) {
            createTable(catalog, false);
            commit(catalog, 1);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            var from = provider.pin(SOURCE, "t1", describe(provider, catalog), "attempt-1");
            commit(catalog, 2);
            var to = provider.pin(SOURCE, "t1", describe(provider, catalog), "attempt-2");
            var oldPlan = provider.changeSet(from, to, ChangeSetMode.APPEND_ONLY);
            assertThat(provider.verify(from, to, oldPlan).complete()).isTrue();

            var id = Identifier.create("db", "items");
            String original = ((FileStoreTable) catalog.getTable(id)).uuid();
            catalog.renameTable(id, Identifier.create("db", "archived"), false);
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.STRING()).option("bucket", "1")
                    .option("bucket-key", "id").build(), false);
            commit(catalog, 10);
            commit(catalog, 20);
            assertThat(((FileStoreTable) catalog.getTable(id)).uuid()).isNotEqualTo(original);
            assertThatThrownBy(() -> provider.verify(from, to, oldPlan))
                    .isInstanceOf(MaterializationSourceException.class);
        }
    }

    @Test
    void overwriteIntervalIsNotProvable() throws Exception {
        try (Catalog catalog = catalog()) {
            createTable(catalog, false);
            commit(catalog, 1);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            PinnedSource from = provider.pin(SOURCE, "t1", describe(provider, catalog), "attempt-1");
            overwrite(catalog, 2);
            PinnedSource to = provider.pin(SOURCE, "t1", describe(provider, catalog), "attempt-2");

            assertThatThrownBy(() -> provider.changeSet(from, to, ChangeSetMode.APPEND_ONLY))
                    .isInstanceOf(MaterializationSourceException.class)
                    .extracting(failure -> ((MaterializationSourceException) failure).reason())
                    .isEqualTo(MaterializationSourceFailureReason.PROOF_INCOMPLETE);

            ChangeSetPlan unproven = new ChangeSetPlan(SOURCE, from.snapshot(), to.snapshot(),
                    ChangeSetMode.APPEND_ONLY, "plan:overwrite", java.time.Instant.now(),
                    java.util.List.of());
            assertThat(provider.verify(from, to, unproven).complete()).isFalse();
        }
    }

    @Test
    void primaryKeyTableNeverClaimsAppendOnly() throws Exception {
        try (Catalog catalog = catalog()) {
            createTable(catalog, true);
            commit(catalog, 1);
            var provider = new PaimonMaterializationSourceProvider("lake", catalog);
            MaterializationCapabilities capabilities = provider.capabilities(SOURCE);
            assertThat(capabilities.snapshotPin()).isTrue();
            assertThat(capabilities.appendOnlyProof()).isFalse();
            assertThat(capabilities.changeSet()).isTrue();
            assertThat(capabilities.supports(ChangeSetMode.APPEND_ONLY)).isFalse();

            PinnedSource from = provider.pin(SOURCE, "t1", describe(provider, catalog), "attempt-1");
            commit(catalog, 2);
            PinnedSource to = provider.pin(SOURCE, "t1", describe(provider, catalog), "attempt-2");
            assertThatThrownBy(() -> provider.changeSet(from, to, ChangeSetMode.APPEND_ONLY))
                    .isInstanceOf(MaterializationSourceException.class)
                    .extracting(failure -> ((MaterializationSourceException) failure).reason())
                    .isEqualTo(MaterializationSourceFailureReason.CHANGESET_UNSUPPORTED);
        }
    }

    private static List<Row> readThroughConnector(Catalog catalog, ConnectorReadSelection selected) throws Exception {
        var session = new ReadSession();
        var transaction = ConnectorTransactionHandle.empty();
        try (var registry = new PaimonSplitRegistry()) {
            registry.beginQuery(session);
            var metadata = new PaimonMetadata(catalog, "lake", registry);
            var splits = new PaimonSplitManager(metadata.getCatalogName(), catalog, registry);
            var bound = metadata.bindRead(session, selected.handle());
            assertThat(bound.sourceIdentity()).isEqualTo(selected.sourceIdentity());
            assertThat(metadata.bindRead(session, bound.handle())).isEqualTo(bound);
            metadata.validateReadBinding(session, bound);
            var source = splits.getBoundSplits(transaction, session, metadata, bound,
                    DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard());
            try {
                var physical = source.getNextBatch(8).stream().map(PaimonSplit.class::cast).toList();
                assertThat(physical.stream().mapToLong(PaimonSplit::rowCount).sum()).isOne();
                assertThat(source.isFinished()).isTrue();
            } finally {
                source.close();
            }

            var columns = metadata.getColumnHandles(session, bound.handle());
            var readers = new PaimonPageSourceProvider(registry);
            var sdkSplits = splits.getSplits(transaction, session, bound.handle(),
                    DynamicFilter.ALL, Constraint.EMPTY);
            var result = new java.util.ArrayList<Row>();
            try {
                while (!sdkSplits.isFinished()) {
                    for (var split : sdkSplits.getNextBatch(8)) {
                        var reader = readers.createPageSource(transaction, session, split, bound.handle(),
                                List.of(columns.get("id"), columns.get("value")), DynamicFilter.ALL);
                        try {
                            while (!reader.isFinished()) {
                                var page = reader.getNextPage();
                                if (page == null) break;
                                for (var row : page.rows()) {
                                    result.add(new Row(row.getLong("id"), row.getString("value")));
                                }
                            }
                        } finally {
                            reader.close();
                        }
                    }
                }
            } finally {
                sdkSplits.close();
            }
            session.closed = true;
            registry.releaseQuery(session);
            return result;
        }
    }

    /** The local test owns its SDK query lifetime, not a Native execution admission. */
    private static final class ReadSession implements ConnectorSession, ConnectorQueryAuthority {
        private int operations;
        private boolean closed;

        @Override public String queryId() { return "retained-tag-sdk"; }
        @Override public boolean isClosed() { return closed; }
        @Override public void requireDrained() { assertThat(operations).isZero(); }
        @Override public ConnectorQueryOperation enterOperation() {
            assertThat(closed).isFalse();
            operations++;
            return () -> operations--;
        }
        @Override public String getUser() { return "test"; }
        @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "t1"); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(this); }
    }

    private static SourceSnapshotRef describe(
            PaimonMaterializationSourceProvider provider, Catalog catalog) {
        try {
            FileStoreTable table = (FileStoreTable) catalog.getTable(
                    Identifier.create("db", "items"));
            return provider.describe(SOURCE, "t1",
                    Long.toString(table.snapshotManager().latestSnapshotId()), POLICY);
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    private Catalog catalog() {
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    private static List<Row> rows(Table table) throws Exception {
        var builder = table.newReadBuilder();
        var result = new java.util.ArrayList<Row>();
        try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                result.add(new Row(row.getLong(0), row.getString(1).toString()));
            }
        }
        return result;
    }

    private record Row(long id, String value) {}

    private static void createTable(Catalog catalog, boolean primaryKey) throws Exception {
        catalog.createDatabase("db", false);
        Schema.Builder builder = Schema.newBuilder()
                .column("id", DataTypes.BIGINT())
                .column("value", DataTypes.STRING())
                .option("bucket", "1");
        if (primaryKey) {
            builder.primaryKey("id");
        } else {
            builder.option("bucket-key", "id");
        }
        catalog.createTable(Identifier.create("db", "items"), builder.build(), false);
    }

    private static void commit(Catalog catalog, long id) throws Exception {
        Table table = catalog.getTable(Identifier.create("db", "items"));
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
             BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(id, BinaryString.fromString("val-" + id)));
            commit.commit(write.prepareCommit());
        }
    }

    private static void overwrite(Catalog catalog, long id) throws Exception {
        Table table = catalog.getTable(Identifier.create("db", "items"));
        BatchWriteBuilder builder = table.newBatchWriteBuilder().withOverwrite(Map.of());
        try (BatchTableWrite write = builder.newWrite();
             BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(id, BinaryString.fromString("val-" + id)));
            commit.commit(write.prepareCommit());
        }
    }

    private static List<String> holds(Catalog catalog) throws Exception {
        FileStoreTable table = (FileStoreTable) catalog.getTable(Identifier.create("db", "items"));
        return table.tagManager().tags().values().stream()
                .flatMap(List::stream)
                .filter(name -> name.startsWith("pangrova_materialization_"))
                .toList();
    }
}
