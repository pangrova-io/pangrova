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
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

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
                    .option("compaction.min.file-num", "2").build(), false);
            var table = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(PaimonFixedPrimaryKeyCompaction.supports(table)).isTrue();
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
            PaimonAppendCompactionStage.Result result;
            try (var stage = PaimonAppendCompactionStage.fixedPrimaryKey(table, parent, reopened,
                    encoded.bytes(), encoded.sha256(), user, Files.createDirectory(directory.resolve("spill")),
                    physicalBudget, 1024 * 1024, () -> {})) {
                result = stage.execute(() -> {});
                assertThat(result.message().removed()).hasSize(decoded.files().size());
                assertThat(result.message().produced()).isNotEmpty();
                assertThat(result.output().physicalObjects()).isPositive();
            }
            // The original stage has joined its owned SDK executor before the separate publication.
            var originalAgain = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                    table, parent, table.fileIO(), budget, () -> {});
            var settled = PaimonCompactionStageMessage.decodeFixedPrimaryKey(
                    table, parent, originalAgain, 0, result.message().wire(), () -> {});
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

    /** Original catalog callback using SDK-produced files and the exact-version provider fixture. */
    private static void verifyCatalogCallback(FileStoreTable local, Snapshot parent, Snapshot candidate,
            PaimonManifestClosure.Budget budget, byte[] stageWire) throws Exception {
        var head = new PaimonSnapshotCommitPolicy.Head(UUID.randomUUID(), "main", "s3://bucket/root/events",
                Sha256Digests.sha256Hex("fixed-key-closure"), UUID.randomUUID(), parent.id());
        String fingerprint = PaimonTableIdentity.schemaFingerprint(local.schema());
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "installed", 1),
                "tenant", head.tableId(), head.branch(), "db", "events", head.scope(), parent.schemaId(), fingerprint);
        var plan = new PaimonStagedObject.Plan(root, head.revision(), parent.id(), candidate.commitUser());
        var owner = new CapturedPreparation(root, candidate);
        try (var originalIo = fixedInput(local, parent, head, budget)) {
            var bound = PaimonRetainedSchema.open(head, fingerprint, parent, originalIo, budget);
            var exact = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                    bound.table(), parent, originalIo, bound.remaining(), () -> {});
            var settled = PaimonCompactionStageMessage.decodeFixedPrimaryKey(
                    bound.table(), parent, exact, 0, stageWire, () -> {});
            try (var callback = PaimonPreparedCompactionCommit.fixedPrimaryKey(plan, parent.uuid(), parent,
                    exact, List.of(settled), owner,
                    snapshot -> fixedInput(local, snapshot, head, budget),
                    () -> {})) {
                assertThat(callback.commit(parent.uuid(), candidate, head.branch(), List.of())).isTrue();
                assertThat(callback.result().snapshot()).isEqualTo(candidate.id());
                assertThat(owner.retained).isNotEmpty();
                assertThat(callback.result().memberCount()).isEqualTo(owner.retained.size());
                PaimonPreparedCompactionCommit.requireProposal(plan, parent.uuid(), owner.proposal);
            }
        }
    }

    private static PaimonSharedObjectFileIO fixedInput(FileStoreTable local, Snapshot snapshot,
            PaimonSnapshotCommitPolicy.Head head, PaimonManifestClosure.Budget budget) throws java.io.IOException {
        var selected = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                local, snapshot, local.fileIO(), budget, () -> {});
        return PaimonSharedObjectFileIOTest.snapshotInput(local, head, selected.physical());
    }

    private static final class CapturedPreparation implements PaimonCompactionAuthority.Preparation {
        private final PaimonRetainedPublication.Root root;
        private final Snapshot candidate;
        private PaimonCatalogProposal proposal;
        private List<CatalogObjectMembership.Receipt> retained;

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
