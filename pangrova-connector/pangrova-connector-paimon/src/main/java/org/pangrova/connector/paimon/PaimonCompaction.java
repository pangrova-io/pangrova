package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.paimon.enums.PaimonCompactionObservation;
import org.pangrova.types.value.TypedRow;

import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Ordinary catalog SDK compaction. This observes one SDK commit; it is not the
 * authority for Pangrova-retained publications or a distributed task executor.
 */
final class PaimonCompaction {
    private static final Logger LOG = LoggerFactory.getLogger(PaimonCompaction.class);
    private static final long MAX_RECEIPT_SNAPSHOTS = 64;

    private PaimonCompaction() {}

    private record PartitionBucket(BinaryRow partition, int bucket) {}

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
        var before = table.snapshotManager().latestSnapshot();
        run.ifPresent(value -> requireOriginal(table, before, value));
        FileStoreTable compactTable = resolveTableForCompact(table);
        // The existing ordinary SDK bucket compaction semantics are preserved.
        // The distributed retained path will supply its separately bounded plan.
        var splits = compactTable.newReadBuilder().newScan().plan().splits();
        if (splits.isEmpty()) {
            return noWork(0, Optional.empty());
        }

        // Use the SDK's own commit-user generator (including the configured prefix).
        // Carry the coordinator run in the unique SDK attempt for exact observation.
        String commitUser = compactTable.coreOptions().createCommitUser()
                + run.map(value -> "_compact_" + value.runId()).orElse("_compact");
        var ignoreEmpty = Options.fromMap(compactTable.options())
                .getOptional(CoreOptions.SNAPSHOT_IGNORE_EMPTY_COMMIT).orElse(true);
        Set<PartitionBucket> planned = new HashSet<>();
        boolean noDataChange;
        try (var io = new IOManagerImpl(tempDir);
             var writer = compactTable.newWrite(commitUser).withIgnorePreviousFiles(false);
             var commit = compactTable.newCommit(commitUser).withOverwrite(null).ignoreEmptyCommit(ignoreEmpty)) {
            writer.withIOManager(io);
            for (Split split : splits) {
                if (!(split instanceof DataSplit data)) {
                    throw new IllegalArgumentException(
                            "Cannot compact unknown Paimon split " + split.getClass().getName());
                }
                var key = new PartitionBucket(data.partition().copy(), data.bucket());
                if (planned.add(key)) {
                    writer.compact(key.partition(), key.bucket(), true);
                }
            }
            var messages = writer.prepareCommit();
            noDataChange = messages.stream().allMatch(
                    message -> message instanceof CommitMessageImpl impl && impl.isEmpty());
            commit.commit(messages);
        }

        // The SDK call already acknowledged. A later observation failure is not
        // an opposite write outcome and must not turn a committed rewrite into
        // a failed procedure. Read only the uniquely owned snapshot, never a
        // concurrent writer's latest snapshot.
        return observeAcknowledged(compactTable, before, commitUser, planned.size(), noDataChange);
    }

    private static void requireOriginal(FileStoreTable table, Snapshot snapshot, ConnectorMaintenanceRun run) {
        if (!PaimonReadBinder.version(table, snapshot).token().equals(run.versionBefore())) {
            throw new IllegalStateException("Paimon compaction source differs from the admitted table version");
        }
    }

    private static FileStoreTable resolveTableForCompact(FileStoreTable table) {
        return "-2".equals(table.options().getOrDefault("bucket", "1"))
                ? table.copy(Map.of("bucket", "1"))
                : table;
    }

    /** Observe an already acknowledged SDK operation without opening a writer or replaying a commit. */
    static Result observeAcknowledged(FileStoreTable table, Snapshot before, String commitUser,
            int plannedBuckets, boolean noDataChange) {
        try {
            var manager = table.snapshotManager();
            manager.invalidateCache();
            Long latest = manager.latestSnapshotId();
            long minimum = before == null ? Snapshot.FIRST_SNAPSHOT_ID : Math.addExact(before.id(), 1);
            if (latest != null && latest >= minimum) {
                long lower = Math.max(minimum, latest - MAX_RECEIPT_SNAPSHOTS + 1);
                Optional<Snapshot> selected = manager.latestSnapshotOfUser(commitUser, latest, lower);
                if (selected.isEmpty() && minimum < lower) {
                    // Under heavy concurrent writes our own immediate successor can already be outside
                    // the recent window. Inspect exactly that snapshot, not the intervening history.
                    selected = manager.latestSnapshotOfUser(commitUser, minimum, minimum);
                }
                if (selected.isPresent()) {
                    Snapshot own = selected.orElseThrow();
                    if (own.commitIdentifier() == BatchWriteBuilder.COMMIT_IDENTIFIER
                            && commitUser.equals(own.commitUser())) {
                        var receipt = Optional.of(new Receipt(own.id(), own.uuid(), own.commitUser()));
                        if (own.commitKind() == Snapshot.CommitKind.COMPACT) {
                            return new Result(plannedBuckets, PaimonCompactionObservation.COMMITTED, receipt,
                                    PaimonCompactionMetrics.observe(table, own));
                        }
                        if (noDataChange && own.commitKind() == Snapshot.CommitKind.APPEND) {
                            return noWork(plannedBuckets, receipt);
                        }
                    }
                }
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

    private static Result noWork(int plannedBuckets, Optional<Receipt> receipt) {
        return new Result(plannedBuckets, PaimonCompactionObservation.NO_WORK, receipt,
                Optional.of(PaimonCompactionMetrics.NONE));
    }
}
