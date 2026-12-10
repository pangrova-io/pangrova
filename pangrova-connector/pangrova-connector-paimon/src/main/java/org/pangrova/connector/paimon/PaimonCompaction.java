package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.options.Options;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PostponeUtils;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.paimon.enums.PaimonCompactionObservation;
import org.pangrova.types.value.TypedRow;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Ordinary catalog SDK compaction. This observes one SDK commit; it is not the
 * authority for Pangrova-retained publications or a distributed task executor.
 */
final class PaimonCompaction {
    private static final Logger LOG = LoggerFactory.getLogger(PaimonCompaction.class);
    private static final long MAX_RECEIPT_SNAPSHOTS = 64;
    private static final String SOURCE_UUID = "pangrova.compaction.source-uuid";
    private static final String PLANNED_BUCKETS = "pangrova.compaction.planned-buckets";
    private static final String EMPTY_EFFECT = "pangrova.compaction.empty-effect";

    private PaimonCompaction() {}

    /** The actual SDK snapshot, not a guessed current catalog head. */
    record Receipt(long snapshotId, String snapshotUuid, String commitUser) {}

    /** Missing statistics are left absent rather than reported as zero. */
    record Result(int plannedBuckets, PaimonCompactionObservation observation, Optional<Receipt> receipt,
                  Optional<PaimonCompactionMetrics> metrics) {
        TypedRow summary(String table, long durationMs, Optional<ConnectorMaintenanceRun> run) {
            var row = TypedRow.builder()
                    .putString("result", "compact succeeded")
                    .putString("table", table)
                    .putLong("duration_ms", durationMs)
                    .putLong("planned_buckets", plannedBuckets)
                    .putString("compaction_observation", observation.name());
            run.ifPresent(value -> row.putString("maintenance_run_id", value.runId().toString()));
            receipt.ifPresent(value -> row.putLong("committed_snapshot_id", value.snapshotId())
                    .putString("committed_snapshot_uuid", value.snapshotUuid())
                    .putString("commit_user", value.commitUser()));
            metrics.ifPresent(value -> row.putLong("files_compacted", value.filesCompacted())
                    .putLong("files_produced", value.filesProduced())
                    .putLong("bytes_rewritten", value.bytesRewritten())
                    .putLong("bytes_saved", value.bytesSaved()));
            return row.build();
        }
    }

    static Result execute(FileStoreTable table, String tempDir, Optional<ConnectorMaintenanceRun> run)
            throws Exception {
        var manager = table.snapshotManager();
        manager.invalidateCache();
        var before = manager.latestSnapshot();
        if (run.isPresent() && !PaimonReadBinder.version(table, before).token()
                .equals(run.orElseThrow().versionBefore())) {
            // A retry never rewrites a different head. It must recover this run's
            // original source and exact SDK receipt, or remain unconfirmed.
            return recover(table, run.orElseThrow());
        }
        if (before == null) return noWork(0, Optional.empty());
        // Controlled operations have a stable run identity: replay must not
        // generate a second SDK commit user. Uncontrolled calls remain independent.
        String commitUser = run.map(PaimonCompaction::commitUser)
                .orElseGet(() -> table.coreOptions().createCommitUser() + "_compact");
        boolean controlled = run.isPresent();
        return switch (table.bucketMode()) {
            case BUCKET_UNAWARE -> compactUnbucketed(table, before, commitUser, tempDir, controlled);
            case POSTPONE_MODE -> compactPostponed(table, before, commitUser, tempDir, controlled);
            case HASH_FIXED, HASH_DYNAMIC, KEY_DYNAMIC -> compactBucketed(table, before, commitUser,
                    tempDir, controlled);
            default -> throw new UnsupportedOperationException("Unsupported Paimon compaction bucket layout");
        };
    }

    private static Result compactBucketed(FileStoreTable table, Snapshot before, String commitUser,
            String tempDir, boolean controlled) throws Exception {
        // Maintenance targets the captured current snapshot, not a query's historical,
        // incremental, or latest-delta startup selection. The SDK hash and global-key
        // bucket modes share physical partition/bucket identity.
        var ignoreEmpty = Options.fromMap(table.options())
                .getOptional(CoreOptions.SNAPSHOT_IGNORE_EMPTY_COMMIT).orElse(true);
        // The SDK's append spill threshold is a resource hint, but spilling
        // does not release the per-bucket resource containers.
        int writerWindow = Math.max(1, table.coreOptions().writeMaxWritersToSpill());
        // Ingestion may disable background compaction. Only this dedicated writer
        // enables the SDK's compaction manager; the original commit view is unchanged.
        var compactTable = table.bucketMode() == BucketMode.HASH_FIXED && table.coreOptions().writeOnly()
                ? table.copy(Map.of(CoreOptions.WRITE_ONLY.key(), "false")) : table;
        var messages = new ArrayList<CommitMessage>();
        int planned = 0;
        // The exact SDK manifest traversal finishes into a bounded local sort
        // before opening any data writer. Consume one unique group at a time,
        // not a table-wide in-memory set of physical partitions and buckets.
        try (var groups = PaimonCompactionBucketPlan.open(table, before, tempDir)) {
            var key = groups.next();
            while (key != null) {
                try (var io = new IOManagerImpl(tempDir);
                     var writer = compactTable.newWrite(commitUser).withIgnorePreviousFiles(false)) {
                    writer.withIOManager(io);
                    int opened = 0;
                    while (key != null && opened < writerWindow) {
                        writer.compact(key.partition(), key.bucket(), true);
                        opened++;
                        planned = Math.incrementExact(planned);
                        key = groups.next();
                    }
                    messages.addAll(writer.prepareCommit());
                }
            }
        }
        if (planned == 0) return noWork(0, Optional.empty());
        // The metadata sort and all writer windows are already closed. One
        // original SDK commit publishes every prepared effect atomically.
        boolean noDataChange = messages.stream().allMatch(
                message -> message instanceof CommitMessageImpl impl && impl.isEmpty());
        try (var commit = openCompactionCommit(table, commitUser, ignoreEmpty)) {
            publish(commit, messages, before, planned, noDataChange, controlled);
        }

        // The SDK call already acknowledged. A later observation failure is not
        // an opposite write outcome and must not turn a committed rewrite into
        // a failed procedure. Read only the uniquely owned snapshot, never a
        // concurrent writer's latest snapshot.
        return observeAcknowledged(table, before, commitUser, planned, noDataChange, controlled);
    }

    /**
     * BUCKET_UNAWARE writes use the SDK NoopCompactManager: calling writer.compact does not
     * implement this layout's maintenance. Use the official dedicated append planner and tasks.
     */
    private static Result compactUnbucketed(FileStoreTable table, Snapshot before, String commitUser,
            String tempDir, boolean controlled) throws Exception {
        if (!PaimonManifestClosure.ordinaryCompaction(table.coreOptions())
                || !PaimonManifestClosure.ordinaryStorage(table.coreOptions())) {
            throw new UnsupportedOperationException("Unbucketed COMPACT requires ordinary append files");
        }
        if (table.coreOptions().clusteringIncrementalEnabled()) {
            return clusterUnbucketed(table, before, commitUser, tempDir, controlled);
        }
        var tasks = PaimonUnbucketedCompactionPlanning.plan(table, before);
        var manager = table.snapshotManager();
        manager.invalidateCache();
        var source = manager.latestSnapshot();
        if (source == null || source.id() != before.id() || !source.uuid().equals(before.uuid())) {
            throw new IllegalStateException("Paimon compaction source changed during planning");
        }
        if (tasks.isEmpty()) return noWork(0, Optional.empty());

        var partitions = new HashSet<BinaryRow>();
        var messages = new ArrayList<CommitMessage>(tasks.size());
        try (var io = new IOManagerImpl(tempDir); var writer = table.newWrite(commitUser);
             var commit = openCompactionCommit(table, commitUser, true)) {
            writer.withIOManager(io);
            for (var task : tasks) {
                partitions.add(task.partition().copy());
                messages.add(task.doCompact(table, (BaseAppendFileStoreWrite) writer.getWrite()));
            }
            publish(commit, messages, before, partitions.size(), false, controlled);
        }
        return observeAcknowledged(table, before, commitUser, partitions.size(), false, controlled);
    }

    private static Result clusterUnbucketed(FileStoreTable table, Snapshot before, String commitUser,
            String tempDir, boolean controlled) throws Exception {
        var clusters = PaimonIncrementalClustering.plan(table, before);
        if (clusters.isEmpty()) return noWork(0, Optional.empty());
        var commitTable = table.copy(Map.of(CoreOptions.COMMIT_LAST_SAFE_SNAPSHOT.key(),
                Long.toString(before.id())));
        try (var io = new IOManagerImpl(tempDir);
             var commit = openCompactionCommit(commitTable, commitUser, true)) {
            var messages = PaimonIncrementalClustering.rewrite(table, before, clusters, commitUser, io);
            publish(commit, messages, before, clusters.size(), false, controlled);
        }
        return observeAcknowledged(table, before, commitUser, clusters.size(), false, controlled);
    }

    /**
     * Compacts one original postpone-layout snapshot. Raw files first require the
     * official SDK's fixed-bucket routing and rewrite, not the raw writer's compact method.
     */
    private static Result compactPostponed(FileStoreTable table, Snapshot before, String commitUser,
            String tempDir, boolean controlled) throws Exception {
        var raw = PaimonPostponeRawCompaction.plan(table, before);
        if (raw.isPresent()) {
            return compactPostponedRaw(table, before, raw.orElseThrow(), commitUser, tempDir, controlled);
        }
        var ignoreEmpty = Options.fromMap(table.options())
                .getOptional(CoreOptions.SNAPSHOT_IGNORE_EMPTY_COMMIT).orElse(true);
        var messages = new ArrayList<CommitMessage>();
        var commitTable = table.copy(Map.of(CoreOptions.COMMIT_LAST_SAFE_SNAPSHOT.key(),
                Long.toString(before.id())));
        int writerWindow = Math.max(1, table.coreOptions().writeMaxWritersToSpill());
        int planned = 0;
        // Finish the bounded exact metadata sort before any writer opens, then release each
        // writer window. The original resolved layout travels with each physical bucket.
        try (var groups = PaimonCompactionBucketPlan.openResolvedPostpone(table, before, tempDir)) {
            var key = groups.next();
            while (key != null) {
                int total = key.totalBuckets();
                var rewrite = PostponeUtils.tableForPostponeRewrite(table, total, before.id());
                do {
                    try (var io = new IOManagerImpl(tempDir);
                         var writer = rewrite.newWrite(commitUser).withIgnorePreviousFiles(false)) {
                        writer.withIOManager(io);
                        int opened = 0;
                        while (key != null && key.totalBuckets() == total && opened < writerWindow) {
                            writer.compact(key.partition(), key.bucket(), true);
                            planned = Math.incrementExact(planned);
                            opened++;
                            key = groups.next();
                        }
                        messages.addAll(writer.prepareCommit());
                    }
                } while (key != null && key.totalBuckets() == total);
            }
        }
        if (planned == 0) return noWork(0, Optional.empty());
        // The metadata plan and writer windows are closed; one original postpone table commit
        // publishes the prepared effects for every fixed-bucket layout atomically.
        boolean noDataChange = messages.stream().allMatch(
                message -> message instanceof CommitMessageImpl impl && impl.isEmpty());
        try (var commit = openCompactionCommit(commitTable, commitUser, ignoreEmpty)) {
            publish(commit, messages, before, planned, noDataChange, controlled);
        }
        return observeAcknowledged(table, before, commitUser, planned, noDataChange, controlled);
    }

    private static Result compactPostponedRaw(FileStoreTable table, Snapshot before,
            PaimonPostponeRawCompaction.Plan original, String commitUser, String tempDir, boolean controlled)
            throws Exception {
        var commitTable = table.copy(Map.of(CoreOptions.COMMIT_LAST_SAFE_SNAPSHOT.key(),
                Long.toString(before.id())));
        PaimonPostponeRawCompaction.Stage stage;
        try (var io = new IOManagerImpl(tempDir);
             var commit = openCompactionCommit(commitTable, commitUser, true)) {
            stage = PaimonPostponeRawCompaction.stage(table, original, commitUser, io);
            publish(commit, stage.messages(), before, stage.plannedBuckets(), false, controlled);
        }
        return observeAcknowledged(table, before, commitUser, stage.plannedBuckets(), false, controlled);
    }

    /** Compaction publishes its data-file effect, never the SDK's automatic expiration side effects. */
    private static TableCommitImpl openCompactionCommit(FileStoreTable table, String commitUser,
            boolean ignoreEmpty) {
        // Only the commit view is write-only. Fixed-bucket writers still need their compaction manager.
        return table.copy(Map.of(CoreOptions.WRITE_ONLY.key(), "true")).newCommit(commitUser)
                .withOverwrite(null).ignoreEmptyCommit(ignoreEmpty);
    }

    private static String commitUser(ConnectorMaintenanceRun run) {
        var digest = Sha256Digests.sha256();
        for (String part : List.of("pangrova-ordinary-compaction-v1", run.tableId().toString(),
                run.runId().toString(), run.versionBefore())) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        return HexFormat.of().formatHex(digest.digest()) + "_compact_" + run.runId();
    }

    private static void publish(TableCommitImpl commit, List<CommitMessage> messages,
            Snapshot source, int plannedBuckets, boolean noDataChange, boolean controlled) {
        if (!controlled) {
            commit.commit(messages);
            return;
        }
        // Use the SDK's own commit-user/identifier filter and atomic publication.
        // Record immutable source and stage outcome evidence on its snapshot.
        // This is ordinary catalog reconciliation, not a retained-head CAS fence.
        var request = new ManifestCommittable(BatchWriteBuilder.COMMIT_IDENTIFIER, null, messages,
                Map.of(SOURCE_UUID, source.uuid(), PLANNED_BUCKETS, Integer.toString(plannedBuckets),
                        EMPTY_EFFECT, Boolean.toString(noDataChange)));
        commit.filterAndCommitMultiple(List.of(request));
    }

    private static Result recover(FileStoreTable table, ConnectorMaintenanceRun run) {
        var source = PaimonReadBinder.reopenVersion(table, run.versionBefore());
        String commitUser = commitUser(run);
        Snapshot own = findOwnedSnapshot(table, source, commitUser).orElseThrow(() ->
                new IllegalStateException("Paimon compaction source changed without a confirmed run receipt"));
        return recoveredResult(table, source, own, commitUser);
    }

    /** Observe an already acknowledged SDK operation without opening a writer or replaying a commit. */
    static Result observeAcknowledged(FileStoreTable table, Snapshot before, String commitUser,
            int plannedBuckets, boolean noDataChange) {
        return observeAcknowledged(table, before, commitUser, plannedBuckets, noDataChange, false);
    }

    private static Result observeAcknowledged(FileStoreTable table, Snapshot before, String commitUser,
            int plannedBuckets, boolean noDataChange, boolean controlled) {
        try {
            Optional<Snapshot> selected = findOwnedSnapshot(table, before, commitUser);
            if (selected.isPresent()) {
                Snapshot own = selected.orElseThrow();
                if (controlled) {
                    return recoveredResult(table, before, own, commitUser);
                }
                return resultForSnapshot(table, own, commitUser, plannedBuckets, noDataChange);
            }
            if (noDataChange) {
                return noWork(plannedBuckets, Optional.empty());
            }
        } catch (RuntimeException failure) {
            LOG.warn("event=paimon_compaction_receipt_unavailable user={}", commitUser, failure);
        }
        return new Result(plannedBuckets, PaimonCompactionObservation.ACKNOWLEDGED_UNOBSERVED,
                Optional.empty(), Optional.empty());
    }

    private static Optional<Snapshot> findOwnedSnapshot(FileStoreTable table, Snapshot before, String commitUser) {
        var manager = table.snapshotManager();
        manager.invalidateCache();
        Long latest = manager.latestSnapshotId();
        long minimum = before == null ? Snapshot.FIRST_SNAPSHOT_ID : Math.addExact(before.id(), 1);
        if (latest == null || latest < minimum) return Optional.empty();
        long lower = Math.max(minimum, latest - MAX_RECEIPT_SNAPSHOTS + 1);
        var selected = manager.latestSnapshotOfUser(commitUser, latest, lower);
        if (selected.isEmpty() && minimum < lower) {
            // The immediate successor might already be outside the recent window.
            selected = manager.latestSnapshotOfUser(commitUser, minimum, minimum);
        }
        return selected;
    }

    private static Result recoveredResult(FileStoreTable table, Snapshot source, Snapshot own, String commitUser) {
        var properties = own.properties();
        if (properties == null || !source.uuid().equals(properties.get(SOURCE_UUID))) {
            throw new IllegalStateException("Paimon compaction receipt differs from the original snapshot");
        }
        int planned = Integer.parseInt(properties.get(PLANNED_BUCKETS));
        String emptyEffect = properties.get(EMPTY_EFFECT);
        if (planned < 0 || (!"true".equals(emptyEffect) && !"false".equals(emptyEffect))) {
            throw new IllegalStateException("Paimon compaction receipt lacks the exact operation effect");
        }
        return resultForSnapshot(table, own, commitUser, planned, Boolean.parseBoolean(emptyEffect));
    }

    private static Result resultForSnapshot(FileStoreTable table, Snapshot own, String commitUser,
            int plannedBuckets, boolean noDataChange) {
        if (own.commitIdentifier() != BatchWriteBuilder.COMMIT_IDENTIFIER || !commitUser.equals(own.commitUser())) {
            throw new IllegalStateException("Paimon compaction receipt does not identify this SDK operation");
        }
        var receipt = Optional.of(new Receipt(own.id(), own.uuid(), own.commitUser()));
        if (own.commitKind() == Snapshot.CommitKind.COMPACT) {
            return new Result(plannedBuckets, PaimonCompactionObservation.COMMITTED, receipt,
                    PaimonCompactionMetrics.observe(table, own));
        }
        if (noDataChange && own.commitKind() == Snapshot.CommitKind.APPEND) {
            return noWork(plannedBuckets, receipt);
        }
        throw new IllegalStateException("Paimon compaction receipt does not prove its operation outcome");
    }

    private static Result noWork(int plannedBuckets, Optional<Receipt> receipt) {
        return new Result(plannedBuckets, PaimonCompactionObservation.NO_WORK, receipt,
                Optional.of(PaimonCompactionMetrics.NONE));
    }
}
