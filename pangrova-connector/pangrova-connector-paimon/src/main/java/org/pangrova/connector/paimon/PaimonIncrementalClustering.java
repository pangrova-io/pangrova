package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.cluster.IncrementalClusterManager;
import org.apache.paimon.compact.CompactUnit;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.ScanMode;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Ordinary synchronous append clustering. The official SDK selects its incremental
 * units and sorts the selected partition cohort with its spill-capable rolling writer.
 * Distributed range shuffle and retained staged publications are separate contracts.
 */
final class PaimonIncrementalClustering {
    private static final int MAX_PLANNING_FILES = 16_384;

    private PaimonIncrementalClustering() {}

    private record InputFile(String name, long bytes, long rows, long schema, int level,
                             long startSequence, long endSequence) {
        static InputFile of(DataFileMeta file) {
            return new InputFile(file.fileName(), file.fileSize(), file.rowCount(), file.schemaId(),
                    file.level(), file.minSequenceNumber(), file.maxSequenceNumber());
        }
    }

    record Cluster(BinaryRow partition, int outputLevel, List<DataFileMeta> input) {
        Cluster {
            partition = partition.copy();
            input = List.copyOf(input);
        }
    }

    /** Bound and verify the original metadata before the SDK materializes its clustering levels. */
    static List<Cluster> plan(FileStoreTable table, Snapshot snapshot) {
        var original = originalFiles(table, snapshot);
        var manager = new IncrementalClusterManager(table);
        requireSnapshot(manager.snapshot(), snapshot);
        // The official dedicated COMPACT action defaults to the minor strategy for clustering.
        var units = manager.createCompactUnits(false);
        requireCurrent(table, snapshot);
        return verifyUnits(units, original);
    }

    private static Map<BinaryRow, Set<InputFile>> originalFiles(FileStoreTable table, Snapshot snapshot) {
        int limit = Math.min(table.coreOptions().compactionFileNumLimit(), MAX_PLANNING_FILES);
        var entries = table.store().newScan().withSnapshot(snapshot).withKind(ScanMode.ALL).readFileIterator();
        Map<BinaryRow, Set<InputFile>> original = new HashMap<>();
        int count = 0;
        while (entries.hasNext()) {
            checkInterrupted();
            if (++count > limit) {
                throw new UnsupportedOperationException("Incremental clustering exceeds bounded SDK planning");
            }
            var entry = entries.next();
            if (entry.kind() != FileKind.ADD || entry.bucket() != 0
                    || !original.computeIfAbsent(entry.partition().copy(), ignored -> new LinkedHashSet<>())
                            .add(InputFile.of(entry.file()))) {
                throw new IllegalStateException("Incremental clustering requires exact ordinary append inputs");
            }
        }
        return original;
    }

    private static List<Cluster> verifyUnits(Map<BinaryRow, CompactUnit> units,
            Map<BinaryRow, Set<InputFile>> original) {
        Map<BinaryRow, CompactUnit> ordered = new TreeMap<>(
                (left, right) -> Arrays.compareUnsigned(left.toBytes(), right.toBytes()));
        ordered.putAll(units);
        var clusters = new ArrayList<Cluster>(ordered.size());
        for (var entry : ordered.entrySet()) {
            var partition = entry.getKey();
            var unit = entry.getValue();
            var files = original.get(partition);
            if (files == null || unit.files().isEmpty() || unit.outputLevel() <= 0) {
                throw new IllegalStateException("SDK clustering unit has no original physical cohort");
            }
            var selected = new LinkedHashSet<InputFile>();
            for (var file : unit.files()) {
                var identity = InputFile.of(file);
                if (!files.contains(identity) || !selected.add(identity)) {
                    throw new IllegalStateException("SDK clustering unit differs from original snapshot files");
                }
            }
            clusters.add(new Cluster(partition, unit.outputLevel(), unit.files()));
        }
        return List.copyOf(clusters);
    }

    /** Every output file is sorted and leveled by the existing SDK. Publication remains with the caller. */
    static List<CommitMessage> rewrite(FileStoreTable table, Snapshot snapshot, List<Cluster> clusters,
            String commitUser, IOManager io) throws Exception {
        requireCurrent(table, snapshot);
        // The official LOCAL_SORT path orders clustering columns lexicographically.
        // GLOBAL_SORT uses the configured curve; one synchronous task sorts the whole
        // selected partition cohort, not a distributed range-shuffle execution.
        boolean local = table.coreOptions().clusteringIncrementalMode()
                == CoreOptions.ClusteringIncrementalMode.LOCAL_SORT;
        var writeTable = local ? table.copy(Map.of(CoreOptions.CLUSTERING_STRATEGY.key(), "order")) : table;
        var messages = new ArrayList<CommitMessage>(clusters.size());
        try (var writer = writeTable.newWrite(commitUser).withIOManager(io)) {
            var sdk = (BaseAppendFileStoreWrite) writer.getWrite();
            for (var cluster : clusters) {
                checkInterrupted();
                var written = sdk.clusterRewrite(cluster.partition(), 0, cluster.input());
                var outputs = IncrementalClusterManager.upgrade(written, cluster.outputLevel());
                if (rowCount(cluster.input()) != rowCount(outputs)) {
                    throw new IllegalStateException("SDK clustering changed the ordinary append row count");
                }
                messages.add(new CommitMessageImpl(cluster.partition(), 0, BucketMode.UNAWARE_BUCKET,
                        DataIncrement.emptyIncrement(),
                        new CompactIncrement(cluster.input(), outputs, List.of())));
            }
        }
        return List.copyOf(messages);
    }

    private static long rowCount(List<DataFileMeta> files) {
        long rows = 0;
        for (var file : files) rows = Math.addExact(rows, file.rowCount());
        return rows;
    }

    private static void requireCurrent(FileStoreTable table, Snapshot expected) {
        var manager = table.snapshotManager();
        manager.invalidateCache();
        requireSnapshot(manager.latestSnapshot(), expected);
    }

    private static void requireSnapshot(Snapshot actual, Snapshot expected) {
        if (actual == null || actual.id() != expected.id() || !actual.uuid().equals(expected.uuid())) {
            throw new IllegalStateException("Paimon clustering source changed during planning");
        }
    }

    private static void checkInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw new IllegalStateException("Paimon clustering interrupted");
        }
    }
}
