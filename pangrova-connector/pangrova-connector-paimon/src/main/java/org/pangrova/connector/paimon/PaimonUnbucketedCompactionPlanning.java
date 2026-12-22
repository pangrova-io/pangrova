package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.append.AppendCompactCoordinator;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.EndOfScanException;
import org.apache.paimon.table.source.ScanMode;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Expands one ordinary SDK planning batch into bounded, exact partition cohorts.
 * The SDK retains rewrite selection policy; the caller still owns one publication.
 */
final class PaimonUnbucketedCompactionPlanning {
    private static final int MAX_FALLBACK_FILES = 16_384;

    private PaimonUnbucketedCompactionPlanning() {}

    static List<AppendCompactTask> plan(FileStoreTable table, Snapshot original) {
        var first = sdk(table, null);
        if (!first.remaining()) return first.tasks();
        // SDK batchRemainFiles consumes a lookahead entry. Repeatedly invoking
        // that planner is not a complete traversal of the original files.
        return partitionCohorts(table, original);
    }

    private record Batch(List<AppendCompactTask> tasks, boolean remaining) {}

    private static Batch sdk(FileStoreTable table, PartitionPredicate predicate) {
        var coordinator = new AppendCompactCoordinator(table, false, predicate);
        try {
            return new Batch(coordinator.run(), coordinator.batchRemainFiles());
        } catch (EndOfScanException empty) {
            return new Batch(List.of(), false);
        }
    }

    private static List<AppendCompactTask> partitionCohorts(FileStoreTable table, Snapshot original) {
        int limit = table.coreOptions().compactionFileNumLimit();
        var counts = countPartitions(table, original, limit);
        var tasks = new ArrayList<AppendCompactTask>();
        var cohort = new ArrayList<BinaryRow>();
        int files = 0;
        for (var entry : counts.entrySet()) {
            int count = entry.getValue();
            if (files > limit - count) {
                appendCohort(table, cohort, files, tasks);
                cohort.clear();
                files = 0;
            }
            cohort.add(entry.getKey().partition);
            files += count;
        }
        if (!cohort.isEmpty()) appendCohort(table, cohort, files, tasks);
        return List.copyOf(tasks);
    }

    /** One detached SDK partition and its exact unsigned comparison bytes. */
    private static final class OrderedPartition {
        private final BinaryRow partition;
        private final byte[] encoded;

        private OrderedPartition(BinaryRow partition) {
            this.partition = partition.copy();
            this.encoded = this.partition.toBytes();
        }
    }

    /** Counts live immutable SDK metadata only, never physical directory contents. */
    private static Map<OrderedPartition, Integer> countPartitions(
            FileStoreTable table, Snapshot original, int limit) {
        Map<OrderedPartition, Integer> counts = new TreeMap<>(
                (left, right) -> Arrays.compareUnsigned(left.encoded, right.encoded));
        var entries = table.store().newScan().withSnapshot(original).withKind(ScanMode.ALL).readFileIterator();
        int total = 0;
        while (entries.hasNext()) {
            var entry = entries.next();
            if (entry.kind() != FileKind.ADD) {
                throw new IllegalStateException("Paimon original snapshot has unresolved file effects");
            }
            if (++total > MAX_FALLBACK_FILES) {
                throw new UnsupportedOperationException("Unbucketed COMPACT exceeds bounded partition planning");
            }
            if (counts.merge(new OrderedPartition(entry.partition()), 1, Math::addExact) > limit) {
                throw new UnsupportedOperationException("Unbucketed COMPACT partition exceeds one SDK planning batch");
            }
        }
        return counts;
    }

    private static void appendCohort(FileStoreTable table, List<BinaryRow> partitions,
            int inputFiles, List<AppendCompactTask> tasks) {
        var predicate = PartitionPredicate.fromMultiple(table.schema().logicalPartitionType(), partitions);
        var batch = sdk(table, predicate);
        if (batch.remaining()) {
            throw new UnsupportedOperationException("Unbucketed COMPACT partition cohort exceeds one SDK batch");
        }
        var allowed = new HashSet<>(partitions);
        int selected = 0;
        for (var task : batch.tasks()) {
            selected = Math.addExact(selected, task.compactBefore().size());
            if (!allowed.contains(task.partition()) || selected > inputFiles) {
                throw new IllegalStateException("Paimon SDK task differs from its original partition cohort");
            }
            tasks.add(task);
        }
    }
}
