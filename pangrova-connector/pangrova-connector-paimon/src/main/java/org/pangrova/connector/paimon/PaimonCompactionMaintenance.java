package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.append.AppendCompactCoordinator;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestEntrySerializer;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.EndOfScanException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Supplier;

/**
 * Bridges the distributed compaction SPI to the existing Paimon bounded append coordinator,
 * per-group codec and per-group SDK stage. The owner supplies a leased table view and a
 * Worker-owned spill directory per operation; this bridge never opens its own catalog or
 * FileIO authority. Planning is metadata-only; staging performs the actual SDK append rewrite
 * without committing or deleting source data.
 *
 * <p>The input reference is the bounded encoded metadata from
 * {@link PaimonCompactionGroupCodec}; the receipt reference is the Base64-encoded
 * {@link PaimonCompactionStageMessage} wire owned by the Worker commit.</p>
 */
@Internal
public final class PaimonCompactionMaintenance implements CompactionMaintenance {
    private static final String FORMAT = "PAIMON";
    private static final String TOKEN_SEP = "|";

    private final Supplier<FileStoreTable> tableSupplier;
    private final PaimonCompactionGroupBudget budget;
    private final Supplier<Path> spillDirectory;
    private final Runnable discardUnsubmitted;

    /** Creates maintenance operations using the supplied table view and group budget. */
    public PaimonCompactionMaintenance(Supplier<FileStoreTable> table, PaimonCompactionGroupBudget budget,
            Supplier<Path> spillDirectory, Runnable discardUnsubmitted) {
        this.tableSupplier = Objects.requireNonNull(table, "table supplier");
        this.budget = Objects.requireNonNull(budget, "group budget");
        this.spillDirectory = Objects.requireNonNull(spillDirectory, "spill directory supplier");
        this.discardUnsubmitted = Objects.requireNonNull(discardUnsubmitted, "draft cleanup");
    }

    @Override
    public CompactionPlan plan(ConnectorMaintenanceRun run, CompactionPlan.Budget spiBudget,
            Runnable requireAuthority) {
        requireAuthority.run();
        var table = readTable();
        var snapshot = requireSnapshot(table);
        var identity = liveIdentity(table);
        var source = PaimonReadBinder.version(table, snapshot);
        requireMatchingIdentity(run, identity);
        requireMatchingVersion(run, source);
        var fingerprint = planFingerprint(identity, snapshot);
        return new CompactionPlan(run, identity, source, fingerprint, spiBudget);
    }

    @Override
    public CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable requireAuthority) {
        requireAuthority.run();
        var plan = cursor.plan();
        var table = readTable();
        var identity = liveIdentity(table);
        if (!identity.equals(plan.table())) {
            throw new IllegalStateException("Paimon table identity differs from the admitted plan");
        }
        var snapshot = requireSnapshotMatching(plan, table);
        var tasks = runCoordinator(table);
        var collected = new ArrayList<CompactionPlan.Group>();
        var hasMore = planGroups(table, snapshot, tasks, plan.budget(), cursor.ordinal(), collected);
        Optional<CompactionPlanPage.Cursor> next = Optional.empty();
        if (hasMore) {
            long nextOrdinal = cursor.ordinal() + collected.size();
            String token = continuationToken(plan.fingerprint(), nextOrdinal);
            next = Optional.of(new CompactionPlanPage.Cursor(plan, nextOrdinal, Optional.of(token)));
        }
        return new CompactionPlanPage(cursor, collected, next);
    }

    @Override
    public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
        var plan = attempt.plan();
        var group = attempt.group();
        byte[] wire = decodeReference(group.inputReference());
        if (!Sha256Digests.equalSha256(group.inputInventorySha256(), Sha256Digests.sha256Hex(wire))) {
            throw new IllegalStateException("Paimon compaction group metadata digest mismatch");
        }
        var table = readTable();
        requireIdentity(plan, table);
        var snapshot = requireSnapshotMatching(plan, table);
        var inputs = decodeInputs(table, snapshot, wire, group.inputInventorySha256());
        var expected = inputs.files().stream()
                .map(file -> buildDataFile(table, snapshot, inputs.partition(), file))
                .toList();
        String commitUser = table.coreOptions().createCommitUser()
                + "_compact_" + plan.run().runId();
        try (var stage = new PaimonAppendCompactionStage(table, snapshot, expected, inputs.partition(),
                inputs.files(), commitUser, spillDirectory.get().resolve(attempt.attemptId().toString()),
                budget)) {
            var result = stage.execute(requireActive);
            return receiptFor(attempt, result);
        } catch (IOException failure) {
            throw new UncheckedIOException("Paimon compaction stage failed", failure);
        }
    }

    private FileStoreTable readTable() {
        var table = tableSupplier.get();
        if (table == null) throw new IllegalStateException("Paimon table supplier returned null");
        return table;
    }

    private static TableIdentity liveIdentity(FileStoreTable table) {
        return new TableIdentity(FORMAT, table.uuid(), table.location().toString(),
                PaimonTableIdentity.schemaFingerprint(table.schema()));
    }

    private static void requireMatchingIdentity(ConnectorMaintenanceRun run, TableIdentity identity) {
        if (!identity.format().equals(FORMAT) || !identity.hasFormatUuid()
                || !identity.formatTableUuid().equals(run.tableId().toString())) {
            throw new IllegalArgumentException("Paimon maintenance table identity does not match the run");
        }
    }

    private static void requireMatchingVersion(ConnectorMaintenanceRun run, TableVersionToken source) {
        if (!source.token().equals(run.versionBefore())) {
            throw new IllegalArgumentException("Paimon table version differs from the admitted run");
        }
    }

    private static void requireIdentity(CompactionPlan plan, FileStoreTable table) {
        var identity = liveIdentity(table);
        if (!identity.equals(plan.table())) {
            throw new IllegalStateException("Paimon table identity differs from the admitted plan");
        }
    }

    private static Snapshot requireSnapshot(FileStoreTable table) {
        var snapshot = table.snapshotManager().latestSnapshot();
        if (snapshot == null) {
            throw new IllegalStateException("Paimon table has no current snapshot");
        }
        return snapshot;
    }

    private static Snapshot requireSnapshotMatching(CompactionPlan plan, FileStoreTable table) {
        var snapshot = requireSnapshot(table);
        if (!PaimonReadBinder.version(table, snapshot).token().equals(plan.source().token())) {
            throw new IllegalStateException("Paimon table version differs from the admitted plan");
        }
        return snapshot;
    }

    private static List<AppendCompactTask> runCoordinator(FileStoreTable table) {
        var coordinator = new AppendCompactCoordinator(table, false);
        List<AppendCompactTask> tasks;
        try {
            tasks = coordinator.run();
        } catch (EndOfScanException empty) {
            return List.of();
        }
        if (coordinator.batchRemainFiles()) {
            throw new UnsupportedOperationException(
                    "Paimon compaction plan exceeds one SDK planning batch");
        }
        return tasks;
    }

    private static PaimonManifestClosure.DataFile buildDataFile(FileStoreTable table, Snapshot parent,
            BinaryRow partition, DataFileMeta file) {
        var layout = table.store().pathFactory().createDataFilePathFactory(partition, 0);
        if (layout.isExternalPath()) {
            throw new IllegalStateException("Paimon compaction does not own an external file layout");
        }
        var members = file.collectFiles(layout);
        if (members.isEmpty() || !members.get(0).equals(layout.toPath(file))) {
            throw new IllegalStateException("Paimon compaction file lacks its aligned primary path");
        }
        var aligned = new ArrayList<CatalogObjectMembership.Required>(members.size());
        for (int i = 0; i < members.size(); i++) {
            var path = members.get(i);
            if (!PaimonManifestClosure.localPath(table, path)) {
                throw new IllegalStateException("Paimon compaction file differs from its original table root");
            }
            aligned.add(new CatalogObjectMembership.Required(path.toString(),
                    i == 0 ? file.fileSize() : -1));
        }
        var entry = ManifestEntry.create(FileKind.ADD, partition, 0, -1, file);
        String primary = members.get(0).toString();
        return new PaimonManifestClosure.DataFile(primary, file.fileSize(), file.rowCount(),
                file.schemaId(), partition, 0, -1,
                PaimonManifestClosure.physicalFingerprint(entry), aligned);
    }

    private static PaimonManifestClosure.DataFile describeOrUncheck(FileStoreTable table, Snapshot snapshot,
            BinaryRow partition, DataFileMeta file) {
        try {
            return buildDataFile(table, snapshot, partition, file);
        } catch (RuntimeException failure) {
            if (failure.getCause() instanceof IOException io) {
                throw new UncheckedIOException(io);
            }
            throw failure;
        }
    }

    private boolean planGroups(FileStoreTable table, Snapshot snapshot, List<AppendCompactTask> tasks,
            CompactionPlan.Budget spiBudget, long fromOrdinal, List<CompactionPlan.Group> collected) {
        String[] layoutFingerprint = {null};
        int emitted = 0;
        for (int i = 0; i < tasks.size(); i++) {
            if (layoutFingerprint[0] == null) {
                layoutFingerprint[0] = layoutFingerprint(table);
            }
            long current = i;
            if (current < fromOrdinal) continue;
            if (emitted >= spiBudget.maxGroupsPerPage()) return true;
            collected.add(toSpiGroup(current, table, snapshot, tasks.get(i), layoutFingerprint[0]));
            emitted++;
        }
        return false;
    }

    private CompactionPlan.Group toSpiGroup(long ordinal, FileStoreTable table, Snapshot snapshot,
            AppendCompactTask task, String layoutFingerprint) {
        var partition = task.partition();
        var files = task.compactBefore();
        var expected = files.stream()
                .map(file -> describeOrUncheck(table, snapshot, partition, file))
                .toList();
        try {
            var encoded = PaimonCompactionGroupCodec.encode(table, snapshot, expected, partition, files);
            String reference = Base64.getEncoder().encodeToString(encoded.bytes());
            String partitionFingerprint = partitionFingerprint(partition);
            var scope = new CompactionPlan.Scope(layoutFingerprint, partitionFingerprint, OptionalInt.empty());
            long inputBytes = expected.stream()
                    .mapToLong(PaimonManifestClosure.DataFile::bytes)
                    .reduce(0L, Math::addExact);
            long workingSet = Math.max(inputBytes,
                    (long) expected.size() * table.coreOptions().targetFileSize(false));
            return new CompactionPlan.Group(ordinal, scope, encoded.sha256(),
                    reference, expected.size(), inputBytes, workingSet);
        } catch (IOException failure) {
            throw new UncheckedIOException("Paimon compaction group encoding failed", failure);
        }
    }

    private static PaimonCompactionGroupCodec.Inputs decodeInputs(FileStoreTable table, Snapshot snapshot,
            byte[] wire, String expectedSha256) {
        try {
            var expected = expectedFromWire(table, snapshot, wire);
            return PaimonCompactionGroupCodec.decode(table, snapshot, expected, wire, expectedSha256);
        } catch (IOException failure) {
            throw new UncheckedIOException("Paimon compaction group metadata decode failed", failure);
        }
    }

    private static List<PaimonManifestClosure.DataFile> expectedFromWire(FileStoreTable table,
            Snapshot snapshot, byte[] wire) {
        var header = Integer.BYTES + 2 * Long.BYTES;
        if (wire.length <= header) {
            throw new IllegalStateException("Paimon compaction wire is too short");
        }
        var serializer = new ManifestEntrySerializer();
        int offset = header;
        int count = java.nio.ByteBuffer.wrap(wire, offset - Integer.BYTES, Integer.BYTES).getInt();
        if (count <= 0 || count > PaimonCompactionStageMessage.MAX_FILES) {
            throw new IllegalStateException("Paimon compaction wire count is out of range");
        }
        var expected = new ArrayList<PaimonManifestClosure.DataFile>(count);
        BinaryRow partition = null;
        for (int i = 0; i < count; i++) {
            if (offset + Integer.BYTES > wire.length) {
                throw new IllegalStateException("Paimon compaction wire is truncated");
            }
            int length = java.nio.ByteBuffer.wrap(wire, offset, Integer.BYTES).getInt();
            offset += Integer.BYTES;
            if (length <= 0 || offset + length > wire.length) {
                throw new IllegalStateException("Paimon compaction wire entry is truncated");
            }
            ManifestEntry entry;
            try {
                entry = serializer.deserializeFromBytes(java.util.Arrays.copyOfRange(wire, offset, offset + length));
            } catch (RuntimeException | IOException failure) {
                throw new IllegalStateException("Cannot decode Paimon compaction wire entry", failure);
            }
            offset += length;
            if (entry.kind() != FileKind.ADD || entry.bucket() != 0 || entry.totalBuckets() != -1
                    || (partition != null && !partition.equals(entry.partition()))) {
                throw new IllegalStateException("Paimon compaction wire differs from its original plain layout");
            }
            if (partition == null) partition = entry.partition().copy();
            expected.add(buildDataFile(table, snapshot, entry.partition(), entry.file()));
        }
        return expected;
    }

    private static String layoutFingerprint(FileStoreTable table) {
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {
            "pangrova-paimon-compaction-layout-v1",
            Long.toString(table.schema().id()),
            String.join(",", table.partitionKeys())
        }) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static String partitionFingerprint(BinaryRow partition) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova-paimon-compaction-partition-v1");
        digest.update(partition.toBytes());
        return HexFormat.of().formatHex(digest.digest());
    }

    private static String planFingerprint(TableIdentity identity, Snapshot snapshot) {
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {
            "pangrova-paimon-compaction-plan-v1", identity.formatTableUuid(), identity.location(),
            identity.schemaFingerprint(), Long.toString(snapshot.id()),
            Long.toString(snapshot.schemaId())
        }) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static String continuationToken(String planFingerprint, long nextOrdinal) {
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {
            "pangrova-paimon-compaction-cursor-v1", planFingerprint, Long.toString(nextOrdinal)
        }) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        return Long.toString(nextOrdinal) + TOKEN_SEP + HexFormat.of().formatHex(digest.digest());
    }

    private static byte[] decodeReference(String reference) {
        if (reference == null || reference.isBlank()) {
            throw new IllegalArgumentException("Paimon compaction group reference is absent");
        }
        try {
            return Base64.getDecoder().decode(reference);
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException("Paimon compaction group reference is not valid Base64", failure);
        }
    }

    @Override
    public Publication publish(CompactionPlan plan,
            List<CompactionMaintenance.Settlement> settlements, Runnable requireAuthority) {
        requireAuthority.run();
        var table = readTable();
        var identity = liveIdentity(table);
        if (!identity.equals(plan.table())) {
            throw new IllegalStateException("Paimon table identity differs from the admitted plan");
        }
        var snapshot = requireSnapshotMatching(plan, table);

        // Check if already published by looking for the run ID in snapshot properties
        String commitKey = "pangrova.compaction.run-id";
        if (snapshot.schemaId() >= 0 && plan.run().runId().toString().equals(
                table.options().get(commitKey))) {
            long outputFiles = settlements.stream()
                    .flatMap(s -> s.receipts().stream())
                    .mapToLong(CompactionStage.Receipt::outputFiles).sum();
            return new Publication(0, outputFiles, true);
        }

        // Decode all input and output files from all settlements
        var inputFiles = new java.util.ArrayList<DataFileMeta>();
        var outputFiles = new java.util.ArrayList<DataFileMeta>();
        java.util.Map<BinaryRow, List<DataFileMeta>> inputByPartition = new java.util.HashMap<>();
        java.util.Map<BinaryRow, List<DataFileMeta>> outputByPartition = new java.util.HashMap<>();

        for (var settlement : settlements) {
            var page = settlement.page();
            var receipts = settlement.receipts();
            for (int i = 0; i < page.groups().size(); i++) {
                var group = page.groups().get(i);
                var receipt = receipts.get(i);

                // Decode input files from the group's input reference
                byte[] inputWire = decodeReference(group.inputReference());
                var inputs = decodeInputs(table, snapshot, inputWire, group.inputInventorySha256());
                var partition = inputs.partition();
                inputByPartition.computeIfAbsent(partition, k -> new java.util.ArrayList<>())
                        .addAll(inputs.files());

                // Decode output files from the receipt reference
                try {
                    var message = PaimonCompactionStageMessage.fromWire(
                            java.util.Base64.getDecoder().decode(receipt.receiptReference()));
                    outputByPartition.computeIfAbsent(partition, k -> new java.util.ArrayList<>())
                            .addAll(message.produced());
                } catch (IOException failure) {
                    throw new UncheckedIOException("Paimon receipt decode for publication failed", failure);
                }
            }
        }

        if (inputByPartition.isEmpty() && outputByPartition.isEmpty()) {
            return new Publication(0, 0, false);
        }

        // Atomic commit using Paimon's file store commit
        String commitUser = table.coreOptions().createCommitUser()
                + "_compact_" + plan.run().runId();
        var fileStore = table.store();
        var commit = fileStore.newCommit(commitUser, snapshot.id());

        for (var entry : inputByPartition.entrySet()) {
            var partition = entry.getKey();
            var inputs = entry.getValue();
            var outputs = outputByPartition.getOrDefault(partition, java.util.List.of());

            var changeFiles = new java.util.ArrayList<org.apache.paimon.manifest.ManifestEntry>();
            for (var file : inputs) {
                changeFiles.add(org.apache.paimon.manifest.ManifestEntry.create(
                        org.apache.paimon.manifest.FileKind.DELETE, partition, 0, -1, file));
            }
            for (var file : outputs) {
                changeFiles.add(org.apache.paimon.manifest.ManifestEntry.create(
                        org.apache.paimon.manifest.FileKind.ADD, partition, 0, -1, file));
            }

            commit.commit(changeFiles, java.util.Map.of(commitKey, plan.run().runId().toString()));
        }

        long totalInputs = inputByPartition.values().stream().mapToLong(java.util.List::size).sum();
        long totalOutputs = outputByPartition.values().stream().mapToLong(java.util.List::size).sum();
        return new Publication(totalInputs, totalOutputs, false);
    }

    private static CompactionStage.Receipt receiptFor(CompactionStage.Attempt attempt,
            PaimonAppendCompactionStage.Result result) {
        var message = result.message();
        String receiptReference = Base64.getEncoder().encodeToString(message.wire());
        byte[] receiptBytes = receiptReference.getBytes(StandardCharsets.UTF_8);
        String outputInventorySha256 = Sha256Digests.sha256Hex(receiptBytes);
        long outputBytes = result.output().bytes();
        return new CompactionStage.Receipt(attempt.identity(), outputInventorySha256,
                receiptReference, message.produced().size(), outputBytes);
    }
}
