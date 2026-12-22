package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real pinned SDK input/output merge oracle, without opening a new accepted production route. */
class PaimonFixedPrimaryKeyCompactionTest {
    private static final Identifier TABLE = Identifier.create("db", "pk_items");
    @TempDir Path directory;

    @Test
    void officialCompleteBucketRewritePreservesNullsAndSequenceOrderedRetracts() throws Exception {
        var local = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(local,
                new org.apache.paimon.fs.Path(directory.resolve("warehouse").toString()))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.STRING()).primaryKey("id")
                    .option("bucket", "1").option("write-only", "true")
                    .option("sort-spill-threshold", "2")
                    .option("compaction.min.file-num", "2").build(), false);
            var table = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(PaimonFixedPrimaryKeyCompaction.supports(table)).isTrue();
            verifyDraftSequenceModeRemainsScan(table);
            write(table, GenericRow.of(7L, text("first")), GenericRow.of(2L, text("removed")));
            var old = table.latestSnapshot().orElseThrow().id();
            write(table, GenericRow.of(7L, (Object) null), GenericRow.ofKind(RowKind.DELETE, 2L, text("removed")),
                    GenericRow.of(4L, text("old")));
            write(table, GenericRow.of(2L, text("back")), GenericRow.ofKind(RowKind.DELETE, 4L, text("old")));
            var parent = table.latestSnapshot().orElseThrow();
            assertThat(rows(table)).isEqualTo(expected(2L, "back", 7L, null));

            var source = new ArrayList<DataFileMeta>();
            var entries = table.store().newScan().withSnapshot(parent).readFileIterator();
            while (entries.hasNext()) source.add(entries.next().file());
            assertThat(PaimonRetainedMergeScan.knownRows(source)).isEqualTo(-1);
            var retracted = source.stream().filter(file -> file.deleteRowCount().orElse(0L) > 0)
                    .findFirst().orElseThrow();
            assertThat(PaimonRetainedMergeScan.knownRows(List.of(retracted))).isEqualTo(-1);
            assertThat(source).hasSizeGreaterThan(1);
            var budget = PaimonManifestClosure.Budget.maximum();
            var selected = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                    table, parent, table.fileIO(), budget, () -> {});
            assertThat(selected.completeBucket(0).stream().map(DataFileMeta::fileName))
                    .containsExactlyInAnyOrderElementsOf(source.stream().map(DataFileMeta::fileName).toList());
            assertThat(selected.physical().dataFiles()).hasSize(source.size());
            var encoded = PaimonCompactionGroupCodec.encodeFixedPrimaryKey(table, parent, selected, 0, () -> {});
            var reopened = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                    table, parent, table.fileIO(), budget, () -> {});
            var decoded = PaimonCompactionGroupCodec.decodeFixedPrimaryKey(
                    table, parent, reopened, encoded.bytes(), encoded.sha256(), () -> {});
            assertThat(decoded.files().stream().map(DataFileMeta::fileName))
                    .containsExactlyElementsOf(selected.completeBucket(0).stream().map(DataFileMeta::fileName).toList());
            var user = Sha256Digests.sha256Hex("fixed-compact-" + UUID.randomUUID());
            var physicalBudget = new PaimonCompactionGroupBudget(64, 16L * 1024 * 1024,
                    64, 16L * 1024 * 1024);
            var maintenance = PaimonCompactionMaintenance.fixedPrimaryKey(() -> table, physicalBudget,
                    () -> directory.resolve("spill"), null);
            var identity = new TableIdentity("PAIMON", table.uuid(), table.location().toString(),
                    PaimonTableIdentity.schemaFingerprint(table.schema()));
            var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                    PaimonReadBinder.version(table, parent).token());
            var plan = maintenance.plan(run, identity, new CompactionPlan.Budget(4, 1_000_000, 16, 16_000_000,
                    1_000_000_000L, 8, 16_000_000), () -> {});
            var page = maintenance.nextPage(CompactionPlanPage.Cursor.start(plan), () -> {});
            assertThat(page.groups()).hasSize(1);
            assertThat(page.next()).isEmpty();
            var group = page.groups().get(0);
            assertThat(group.inputInventorySha256()).isEqualTo(encoded.sha256());
            assertThat(Base64.getDecoder().decode(group.inputReference())).isEqualTo(encoded.bytes());
            var attempt = new CompactionStage.Attempt(plan, group, UUID.randomUUID());
            var result = executeInOriginalWorkerSpill(table, maintenance, page, attempt);
            assertThat(result.message().removed()).hasSize(decoded.files().size());
            assertThat(result.message().produced()).isNotEmpty();
            assertThat(result.output().physicalObjects()).isPositive();
            // The original stage has joined its owned SDK executor before the separate publication.
            var reopenedMaintenance = PaimonCompactionMaintenance.fixedPrimaryKey(() -> table, physicalBudget,
                    () -> directory.resolve("spill"), null);
            var receipt = PaimonCompactionMaintenance.receiptFor(attempt, result);
            var settled = reopenedMaintenance.verifyStagedPage(
                    page, List.of(attempt), List.of(receipt), () -> {}).get(0);
            assertThat(settled.digest()).isEqualTo(result.message().digest());
            assertThat(settled.effect()).isEqualTo(result.message().effect());
            try (var commit = table.newCommit(user)) {
                commit.withOperation(Snapshot.Operation.WRITE);
                commit.commit(List.of(settled.message()));
            }
            catalog.invalidateTable(TABLE);
            var current = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(rows(current)).isEqualTo(expected(2L, "back", 7L, null));
            var snapshot = current.latestSnapshot().orElseThrow();
            var currentSelection = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                    current, snapshot, current.fileIO(), budget, () -> {});
            var delta = PaimonCompactionDelta.inspectFixedPrimaryKey(current, parent, selected,
                    snapshot, currentSelection, List.of(settled), () -> {});
            assertThat(delta.removed()).hasSize(decoded.files().size());
            assertThat(delta.produced()).hasSize(result.message().produced().size());
            assertThat(snapshot.totalRecordCount()).isLessThan(parent.totalRecordCount());
            verifyCatalogCallback(current, parent, snapshot, budget, result.message().wire());
            var live = new ArrayList<String>();
            var currentEntries = current.store().newScan().withSnapshot(snapshot).readFileIterator();
            while (currentEntries.hasNext()) live.add(currentEntries.next().file().fileName());
            assertThat(currentSelection.completeBucket(0).stream().map(DataFileMeta::fileName))
                    .containsExactlyInAnyOrderElementsOf(live);
            assertThat(currentSelection.physical().dataFiles().keySet())
                    .doesNotContainAnyElementsOf(selected.physical().dataFiles().keySet());
            assertThat(rows(current.copy(Map.of("scan.snapshot-id", Long.toString(old)))))
                    .isEqualTo(expected(2L, "removed", 7L, "first"));
        }
    }

    private static void verifyDraftSequenceModeRemainsScan(FileStoreTable table) throws Exception {
        PaimonFixedPrimaryKeyWriteEffect.requireInsertSchema(table.schema());
        var snapshotMode = table.copy(Map.of("write.sequence-number-init-mode", "snapshot"));
        assertThat(PaimonFixedPrimaryKeyCompaction.supports(snapshotMode)).isTrue();
        assertThatThrownBy(() -> PaimonFixedPrimaryKeyWriteEffect.requireInsertSchema(snapshotMode.schema()))
                .isInstanceOf(java.io.IOException.class).hasMessageContaining("qualified SDK declaration");
    }

    private PaimonAppendCompactionStage.Result executeInOriginalWorkerSpill(FileStoreTable table,
            PaimonCompactionMaintenance maintenance, CompactionPlanPage page,
            CompactionStage.Attempt attempt) throws Exception {
        try (var owned = PaimonCompactionScratch.open(directory)) {
            var spill = owned.createSpill();
            PaimonAppendCompactionStage.Result result;
            try (var stage = maintenance.openFixedKeyStage(table, page, attempt, spill, 1024 * 1024, () -> {})) {
                result = stage.execute(() -> {});
                // All three source runs overlap and exceed the official spill threshold of two.
                assertThat(spillChildren(spill)).anyMatch(path -> path.getFileName().toString()
                        .startsWith("paimon-io-"));
            }
            assertThat(spillChildren(spill)).isEmpty();
            return result;
        }
    }

    private static List<Path> spillChildren(Path spill) throws Exception {
        try (var children = Files.list(spill)) {
            return children.toList();
        }
    }

    @Test
    void stableTwoBucketPagesAndNonzeroRewritePreserveTheOtherOfficialBucket() throws Exception {
        var local = new LocalFileIO();
        try (var catalog = new FileSystemCatalog(local,
                new org.apache.paimon.fs.Path(directory.resolve("multi-bucket-warehouse").toString()))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.STRING()).primaryKey("id")
                    .option("bucket", "2").option("write-only", "true")
                    .option("compaction.min.file-num", "2").build(), false);
            var table = (FileStoreTable) catalog.getTable(TABLE);
            for (int wave = 0; wave < 2; wave++) {
                var rows = new GenericRow[12];
                for (int i = 0; i < rows.length; i++) rows[i] = GenericRow.of((long) i, text("wave-" + wave));
                write(table, rows);
            }
            var parent = table.latestSnapshot().orElseThrow();
            var budget = PaimonManifestClosure.Budget.maximum();
            var original = PaimonManifestClosure.inspectFixedPrimaryKeySelection(table, parent, local, budget, () -> {});
            assertThat(original.bucketIds()).containsExactlyInAnyOrder(0, 1);
            assertThat(original.completeBucket(0)).hasSize(2);
            assertThat(original.completeBucket(1)).hasSize(2);
            var overlapping = original.completeBucket(0);
            assertThat(PaimonRetainedMergeScan.knownRows(overlapping)).isEqualTo(-1);
            var single = overlapping.get(0);
            assertThat(PaimonRetainedMergeScan.knownRows(List.of(single))).isEqualTo(single.rowCount());
            assertThat(PaimonFixedPrimaryKeyWriteEffect.verifiedParentSequences(table, parent, original, () -> {}))
                    .isEqualTo(PaimonFixedPrimaryKeyWriteEffect.parentSequences(table, Optional.of(parent),
                            local, () -> {})).containsKeys(0, 1);
            var earlier = table.snapshotManager().snapshot(parent.id() - 1);
            assertThatThrownBy(() -> PaimonFixedPrimaryKeyWriteEffect.verifiedParentSequences(
                    table, earlier, original, () -> {})).isInstanceOf(java.io.IOException.class)
                    .hasMessageContaining("original snapshot");
            var previousRows = rows(table);
            var groupBudget = new PaimonCompactionGroupBudget(16, 16_000_000, 8, 16_000_000);
            var maintenance = PaimonCompactionMaintenance.fixedPrimaryKey(() -> table, groupBudget,
                    () -> directory.resolve("multi-spill"), null);
            var identity = new TableIdentity("PAIMON", table.uuid(), table.location().toString(),
                    PaimonTableIdentity.schemaFingerprint(table.schema()));
            var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "leader", 1,
                    PaimonReadBinder.version(table, parent).token());
            var plan = maintenance.plan(run, identity, new CompactionPlan.Budget(1, 1_000_000, 16, 16_000_000,
                    1_000_000_000L, 8, 16_000_000), () -> {});
            var first = maintenance.nextPage(CompactionPlanPage.Cursor.start(plan), () -> {});
            var second = maintenance.nextPage(first.next().orElseThrow(), () -> {});
            assertThat(first.groups().get(0).scope().bucket().orElseThrow()).isZero();
            var group = second.groups().get(0);
            assertThat(group.scope().bucket().orElseThrow()).isEqualTo(1);
            assertThat(second.next()).isEmpty();
            assertThat(maintenance.nextPage(first.next().orElseThrow(), () -> {})).isEqualTo(second);
            String user = Sha256Digests.sha256Hex("fixed-bucket-one-" + UUID.randomUUID());
            var attempt = new CompactionStage.Attempt(plan, group, UUID.randomUUID());
            PaimonAppendCompactionStage.Result result;
            // The selected bucket also appears after another group in a legal wider page.
            var widePlan = maintenance.plan(run, identity, new CompactionPlan.Budget(2, 1_000_000, 16, 16_000_000,
                    1_000_000_000L, 8, 16_000_000), () -> {});
            var originalPage = maintenance.nextPage(CompactionPlanPage.Cursor.start(widePlan), () -> {});
            assertThat(originalPage.groups()).containsExactly(first.groups().get(0), group);
            var stageAttempt = new CompactionStage.Attempt(widePlan, group, UUID.randomUUID());
            try (var stage = maintenance.openFixedKeyStage(table, originalPage, stageAttempt,
                    directory, 1024 * 1024, () -> {})) {
                assertThat(stage).isNotNull();
            }
            try (var stage = maintenance.openFixedKeyStage(table, second, attempt,
                    Files.createDirectory(directory.resolve("multi-spill")), 1024 * 1024, () -> {})) {
                result = stage.execute(() -> {});
            }
            var verifier = PaimonCompactionMaintenance.fixedPrimaryKey(() -> table, groupBudget,
                    () -> directory.resolve("multi-spill"), null);
            var receipt = PaimonCompactionMaintenance.receiptFor(attempt, result);
            var settled = verifier.verifyStagedPage(second, List.of(attempt), List.of(receipt), () -> {}).get(0);
            try (var commit = table.newCommit(user)) {
                commit.withOperation(Snapshot.Operation.WRITE);
                commit.commit(List.of(settled.message()));
            }
            table.snapshotManager().invalidateCache();
            var current = table.latestSnapshot().orElseThrow();
            var selected = PaimonManifestClosure.inspectFixedPrimaryKeySelection(table, current, local, budget, () -> {});
            var delta = PaimonCompactionDelta.inspectFixedPrimaryKey(
                    table, parent, original, current, selected, List.of(settled), () -> {});
            assertThat(delta.removed()).allMatch(file -> file.bucket() == 1);
            assertThat(delta.produced()).allMatch(file -> file.bucket() == 1);
            assertThat(selected.completeBucket(0)).isEqualTo(original.completeBucket(0));
            assertThat(rows(table)).isEqualTo(previousRows);
        }
    }

    /** Original catalog callback using SDK-produced files and the exact-version provider fixture. */
    private static void verifyCatalogCallback(FileStoreTable local, Snapshot parent, Snapshot candidate,
            PaimonManifestClosure.Budget budget, byte[] stageWire) throws Exception {
        var route = ObjectLocation.forRoot(ExactSourceReadContract.PAIMON_REVISION_PROFILE, StorageType.S3,
                "s3://bucket/root/events", "https://storage.example", "region",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                Map.of("path-style-access", "false"));
        var head = new PaimonSnapshotCommitPolicy.Head(UUID.randomUUID(), "main", "s3://bucket/root/events",
                route.revisionScopeSha256(), UUID.randomUUID(), parent.id());
        String fingerprint = PaimonTableIdentity.schemaFingerprint(local.schema());
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                "tenant", head.tableId(), head.branch(), "db", "events", head.scope(), parent.schemaId(), fingerprint);
        var plan = new PaimonStagedObject.Plan(root, head.revision(), parent.id(), candidate.commitUser());
        var owner = new CapturedPreparation(root, candidate);
        try (var originalIo = fixedInput(local, parent, head, budget, route).io()) {
            var bound = PaimonRetainedSchema.open(head, fingerprint, parent, originalIo, budget);
            var exact = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                    bound.table(), parent, originalIo, bound.remaining(), () -> {});
            var settled = PaimonCompactionStageMessage.decodeFixedPrimaryKey(
                    bound.table(), parent, exact, 0, stageWire, () -> {});
            try (var callback = PaimonPreparedCompactionCommit.fixedPrimaryKey(plan, parent.uuid(), parent,
                    exact, List.of(settled), owner,
                    snapshot -> fixedInput(local, snapshot, head, budget, route).io(),
                    () -> {})) {
                assertThat(callback.commit(parent.uuid(), candidate, head.branch(), List.of())).isTrue();
                assertThat(callback.result().snapshot()).isEqualTo(candidate.id());
                assertThat(owner.retained).isNotEmpty();
                assertThat(callback.result().memberCount()).isEqualTo(owner.retained.size());
                PaimonPreparedCompactionCommit.requireProposal(plan, parent.uuid(), owner.proposal);
                verifyRetainedMerge(local, candidate, head, budget, route, callback.result(), owner);
            }

            var stopped = new CapturedPreparation(root, candidate);
            try (var callback = PaimonPreparedCompactionCommit.fixedPrimaryKey(plan, parent.uuid(), parent,
                    exact, List.of(settled), stopped,
                    snapshot -> fixedInput(local, snapshot, head, budget, route).io(),
                    () -> {
                        if (stopped.restore().isPresent()) {
                            throw new IllegalStateException("Original attempt stopped after retaining its proposal");
                        }
                    })) {
                assertThatThrownBy(() -> callback.commit(parent.uuid(), candidate, head.branch(), List.of()))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("after retaining its proposal");
                assertThat(stopped.restore()).isPresent();
                assertThat(stopped.published).isFalse();
                assertThat(stopped.retained).isNotEmpty();
                PaimonPreparedCompactionCommit.requireProposal(plan, parent.uuid(), stopped.proposal);
            }
        }
    }

    private static void verifyRetainedMerge(FileStoreTable local, Snapshot snapshot,
            PaimonSnapshotCommitPolicy.Head head, PaimonManifestClosure.Budget budget, ObjectLocation route,
            PaimonRetainedPublication publication, CapturedPreparation owner) throws Exception {
        var fixture = fixedInput(local, snapshot, head, budget, route);
        try (var ignored = fixture.io()) {
            var request = new PaimonAcceptedRequest(publication, owner.proposal, PaimonAcceptedRequestKind.COMPACT);
            verifyWorkerParentSequenceReuse(request, owner.retained, route, fixture.owner().store, budget);
            var declaration = new SourceCatalogDeclaration(publication.root().deployment(), "paimon",
                    Map.of("warehouse", "s3://bucket/root"), Set.of("tenant"));
            var candidates = new ArrayList<PaimonRetainedFileRead>();
            int membersPerPage = 2;
            // Use the same bounded catalog ordinal iterator as the serving split manager.
            var original = publication.sdkMembers(start -> owner.retained.subList(start,
                    Math.min(start + membersPerPage, owner.retained.size())), () -> {});
            var selection = PaimonRetainedMergeScan.inspect(request, original, route,
                    () -> new PaimonSharedObjectFileIOTest.Owner(StorageType.S3, fixture.owner().store),
                    declaration, false, proof -> assertThat(proof).isEqualTo(publication), () -> {}, batch -> {
                        for (var item : batch) {
                            var selected = item.ordinals().stream().map(i -> owner.retained.get(Math.toIntExact(i)))
                                    .toList();
                            candidates.add(new PaimonRetainedFileRead(publication, item, selected));
                        }
                    });
            assertThat(selection.snapshotId()).hasValue(snapshot.id());
            assertThat(candidates).isNotEmpty();
            assertThat(original.hasNext()).isFalse();
            var permuted = new ArrayList<>(owner.retained);
            java.util.Collections.swap(permuted, membersPerPage - 1, membersPerPage);
            var reordered = publication.sdkMembers(start -> permuted.subList(start,
                    Math.min(start + membersPerPage, permuted.size())), () -> {});
            assertThatThrownBy(() -> PaimonRetainedMergeScan.inspect(request, reordered, route,
                    () -> { throw new AssertionError("Misordered receipts opened the SDK provider"); },
                    declaration, false, proof -> assertThat(proof).isEqualTo(publication), () -> {},
                    ignoredBatch -> { throw new AssertionError("Misordered receipts emitted a split"); }))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("unique ordered object identities");
            var statistics = selection.statistics();
            assertThat(statistics.sourceWorkUnits()).isEqualTo(candidates.size());
            assertThat(statistics.rowCount()).isEqualTo(rows(local).size());
            assertThat(statistics.dataSize()).isEqualTo(candidates.stream().flatMap(read -> read.members().stream())
                    .mapToLong(CatalogObjectMembership.Receipt::bytes).sum());
            for (var read : candidates) {
                var split = read.submissionSplit();
                assertThat(ExactSourceReadContract.isPaimonMerge(split)).isTrue();
                assertThat(ExactSourceReadContract.memberRevisions(split)).hasSize(read.members().size());
                assertThat(ExactSourceReadContract.publicationRoot(split)).contains(head.tableRoot());
                ExactSourceReadContract.requireTaskReaderSupported(split, TaskKind.TASK_KIND_READ);
            }
            assertThat(fixture.owner().store.heads).isZero();
            assertThat(fixture.owner().store.lists).isZero();
        }
    }

    private static void verifyWorkerParentSequenceReuse(PaimonAcceptedRequest original,
            List<CatalogObjectMembership.Receipt> members, ObjectLocation route,
            PaimonSharedObjectFileIOTest.Store store, PaimonManifestClosure.Budget budget) throws Exception {
        java.util.function.Supplier<org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider> stores =
                () -> new PaimonSharedObjectFileIOTest.Owner(StorageType.S3, store);
        try (var input = PaimonCatalogAppendSession.openAccepted(original, members.iterator(), route, stores)) {
            var snapshot = input.loader().load().orElseThrow();
            var bound = PaimonRetainedSchema.open(input.head(), original.accepted().root().schemaFingerprint(),
                    snapshot, input.io(), budget);
            var verified = PaimonFixedAppendDraftSession.verifyParent(original, input, snapshot, bound);
            int afterVerification = store.ranges.size();
            var sequences = verified.sequences(input.loader());
            assertThat(store.ranges).hasSize(afterVerification);
            assertThat(sequences).isNotEmpty().isEqualTo(PaimonFixedPrimaryKeyWriteEffect.parentSequences(
                    bound.table(), Optional.of(snapshot), input.io(), () -> {}));
            var other = PaimonOriginalAppendParent.from(input.head(), original.accepted().root(),
                    original.accepted().root().schemaFingerprint(), Optional.of(original));
            assertThatThrownBy(() -> verified.sequences(other)).isInstanceOf(java.io.IOException.class)
                    .hasMessageContaining("same verified parent owner");
        }
        assertThatThrownBy(() -> PaimonCatalogAppendSession.openAccepted(original,
                members.subList(0, members.size() - 1).iterator(), route, stores))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("inventory count differs");
    }

    private record FixedInput(PaimonSharedObjectFileIO io, PaimonSharedObjectFileIOTest.Owner owner) {}

    private static FixedInput fixedInput(FileStoreTable local, Snapshot snapshot,
            PaimonSnapshotCommitPolicy.Head head, PaimonManifestClosure.Budget budget,
            ObjectLocation route) throws java.io.IOException {
        var selected = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                local, snapshot, local.fileIO(), budget, () -> {});
        var owner = new PaimonSharedObjectFileIOTest.Owner(StorageType.S3, false);
        var inventory = new HashMap<String, PaimonRetainedObjects.Member>();
        for (var member : selected.physical().objects()) {
            var localFile = Path.of(member.uri());
            String relative = Path.of(local.location().toString()).relativize(localFile).toString();
            byte[] bytes = Files.readAllBytes(localFile);
            String version = "exact-" + Sha256Digests.sha256Hex(relative);
            owner.store.replace(relative, version, bytes);
            inventory.put(head.tableRoot() + "/" + relative, new PaimonRetainedObjects.Member(
                    head.namespaceId(), route.exactRevision(relative, version, bytes.length),
                    Sha256Digests.sha256Hex(bytes)));
        }
        return new FixedInput(PaimonSharedObjectFileIO.retained(head.tableRoot(), route, owner,
                new PaimonRetainedObjects(head.scope(), inventory)), owner);
    }

    private static final class CapturedPreparation implements PaimonCompactionAuthority.Preparation {
        private final PaimonRetainedPublication.Root root;
        private final Snapshot candidate;
        private PaimonCatalogProposal proposal;
        private List<CatalogObjectMembership.Receipt> retained;
        private boolean published;

        private CapturedPreparation(PaimonRetainedPublication.Root root, Snapshot candidate) {
            this.root = root;
            this.candidate = candidate;
        }

        @Override public Optional<PaimonCatalogProposal> restore() { return Optional.ofNullable(proposal); }

        @Override public void retain(PaimonCatalogProposal value, List<CatalogObjectMembership.Receipt> members) {
            assertThat(proposal).isNull();
            proposal = value;
            retained = List.copyOf(members);
        }

        @Override public PaimonRetainedPublication publish(PaimonCatalogProposal value) {
            assertThat(value).isEqualTo(proposal);
            published = true;
            return new PaimonRetainedPublication(root, UUID.randomUUID(), candidate.id(), candidate.commitUser(),
                    value.requestDigest(), value.membershipDigest(), retained.size());
        }

        @Override public PaimonCompactionAuthority.CompletedStages completed() { throw new AssertionError(); }
        @Override public void begin() { throw new AssertionError(); }
        @Override public PaimonStagedObject reserve(PaimonStagedObject.Plan plan, String uri, long bytes,
                String sha256) { throw new AssertionError(); }
        @Override public void start(PaimonStagedObject slot) { throw new AssertionError(); }
        @Override public void acknowledge(PaimonStagedObject slot, ExactObjectRevision revision) {
            throw new AssertionError();
        }
        @Override public ExactObjectRevision observed(PaimonStagedObject slot) { throw new AssertionError(); }
        @Override public CatalogObjectMembership.Receipt confirm(PaimonStagedObject slot,
                ExactObjectRevision revision, String digest) { throw new AssertionError(); }
    }

    private static void write(FileStoreTable table, GenericRow... rows) throws Exception {
        String user = "append-" + UUID.randomUUID();
        try (var writer = table.newWrite(user); var commit = table.newCommit(user)) {
            for (var row : rows) writer.write(row);
            commit.commit(writer.prepareCommit());
        }
    }

    private static BinaryString text(String value) { return BinaryString.fromString(value); }

    private static Map<Long, String> expected(long a, String av, long b, String bv) {
        var result = new HashMap<Long, String>();
        result.put(a, av);
        result.put(b, bv);
        return result;
    }

    private static Map<Long, String> rows(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        var result = new HashMap<Long, String>();
        try (var reader = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                result.put(row.getLong(0), row.isNullAt(1) ? null : row.getString(1).toString());
            }
        }
        return result;
    }
}
