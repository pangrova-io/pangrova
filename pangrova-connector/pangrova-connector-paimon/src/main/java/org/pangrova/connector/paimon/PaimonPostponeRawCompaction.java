package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.operation.FileSystemWriteRestore;
import org.apache.paimon.postpone.BucketFiles;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PostponeUtils;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.FixedBucketRowKeyExtractor;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ScanMode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Ordinary synchronous postpone-bucket compaction using the official SDK routing,
 * fixed writer, original-snapshot restore and BucketFiles compact-increment rules.
 * All staged writes and raw file removals are handed to the single owning SDK commit.
 */
final class PaimonPostponeRawCompaction {
    private PaimonPostponeRawCompaction() {}

    record Stage(int plannedBuckets, List<CommitMessage> messages) {
        Stage { messages = List.copyOf(messages); }
    }

    record Plan(Snapshot snapshot, Map<BinaryRow, Set<RawFile>> inventory) {
        Plan {
            var stable = new LinkedHashMap<BinaryRow, Set<RawFile>>();
            inventory.forEach((partition, files) ->
                    stable.put(partition.copy(), Collections.unmodifiableSet(new LinkedHashSet<>(files))));
            inventory = Collections.unmodifiableMap(stable);
        }
    }

    private record Bucket(BinaryRow partition, int bucket) {
        Bucket { partition = partition.copy(); }
    }

    private record RawFile(String name, long bytes, long rows, long schemaId, long minSequence, long maxSequence) {
        static RawFile of(DataFileMeta file) {
            return new RawFile(file.fileName(), file.fileSize(), file.rowCount(), file.schemaId(),
                    file.minSequenceNumber(), file.maxSequenceNumber());
        }
    }

    /** Select raw metadata before allocating a writer, leaving resolved-only tables on their existing path. */
    static Optional<Plan> plan(FileStoreTable table, Snapshot snapshot) {
        int limit = planningLimit(table);
        var raw = table.newSnapshotReader().withSnapshot(snapshot.id()).withBucket(BucketMode.POSTPONE_BUCKET)
                .readFileIterator();
        var inventory = rawFiles(raw, limit);
        if (inventory.isEmpty()) return Optional.empty();
        var options = table.coreOptions();
        if (table.bucketMode() != BucketMode.POSTPONE_MODE || table.primaryKeys().isEmpty()
                || !PaimonManifestClosure.ordinaryCompaction(options)
                || !PaimonManifestClosure.ordinaryStorage(options)
                || !PaimonManifestClosure.ordinarySchema(table.rowType())) {
            throw new UnsupportedOperationException("Raw postpone COMPACT requires ordinary primary-key files");
        }
        var all = table.store().newScan().withSnapshot(snapshot).withKind(ScanMode.ALL).readFileIterator();
        if (!inventory.equals(rawFiles(all, limit))) {
            throw new IllegalStateException("Postpone raw plan differs from the original SDK snapshot scan");
        }
        return Optional.of(new Plan(snapshot, inventory));
    }

    static Stage stage(FileStoreTable table, Plan original, String commitUser, IOManager io) throws Exception {
        var snapshot = original.snapshot();
        var inventory = original.inventory();
        if (inventory.isEmpty()) throw new IllegalStateException("Original postpone input has no raw files");
        var resolver = PostponeUtils.createPostponeBucketNumResolver(table, snapshot.id());
        var fixed = new LinkedHashMap<BinaryRow, List<PostponeUtils.CompactBucket>>();
        for (var bucket : PostponeUtils.getLevel0Buckets(table, snapshot.id())) {
            fixed.computeIfAbsent(bucket.partition().copy(), ignored -> new ArrayList<>()).add(bucket);
        }
        var affected = new LinkedHashSet<>(inventory.keySet());
        affected.addAll(fixed.keySet());
        requireCurrent(table, snapshot);
        var messages = new ArrayList<CommitMessage>();
        int buckets = 0;
        int writerId = 0;
        for (var partition : affected) {
            checkInterrupted();
            int total = resolver.numBuckets(partition);
            var view = PostponeUtils.tableForPostponeRewrite(table, total, snapshot.id());
            var expected = inventory.getOrDefault(partition, Set.of());
            var existing = fixed.getOrDefault(partition, List.of());
            if (existing.stream().anyMatch(bucket -> bucket.totalBuckets() != total)) {
                throw new UnsupportedOperationException("Postpone partition requires one resolved SDK bucket layout");
            }
            buckets = Math.addExact(buckets, stagePartition(view, snapshot, partition, expected, existing,
                    commitUser, writerId++, io, messages));
        }
        if (messages.isEmpty()) throw new IllegalStateException("Original postpone compaction has no file effect");
        return new Stage(buckets, messages);
    }

    private static int planningLimit(FileStoreTable table) {
        return Math.min(table.coreOptions().compactionFileNumLimit(), PaimonScanBudget.MAX_METADATA_CANDIDATES);
    }

    /** Count the exact original SDK manifest entries before opening any data writer. */
    private static Map<BinaryRow, Set<RawFile>> rawFiles(Iterator<ManifestEntry> entries, int limit) {
        int scanned = 0;
        var inventory = new LinkedHashMap<BinaryRow, Set<RawFile>>();
        while (entries.hasNext()) {
            checkInterrupted();
            if (++scanned > limit) {
                throw new UnsupportedOperationException("Raw postpone COMPACT exceeds one bounded SDK planning batch");
            }
            var entry = entries.next();
            if (entry.kind() != FileKind.ADD) {
                throw new IllegalStateException("Paimon postpone snapshot contains an unresolved file effect");
            }
            if (entry.bucket() == BucketMode.POSTPONE_BUCKET && !inventory
                    .computeIfAbsent(entry.partition().copy(), ignored -> new LinkedHashSet<>())
                    .add(RawFile.of(entry.file()))) {
                throw new IllegalStateException("Paimon postpone snapshot contains a duplicate raw file");
            }
        }
        return inventory;
    }

    private static int stagePartition(FileStoreTable view, Snapshot snapshot, BinaryRow partition,
            Set<RawFile> expected, List<PostponeUtils.CompactBucket> fixed, String commitUser,
            int writerId, IOManager io, List<CommitMessage> messages) throws Exception {
        var splits = view.newSnapshotReader().withSnapshot(snapshot.id()).withPartitionFilter(List.of(partition))
                .withBucket(BucketMode.POSTPONE_BUCKET).read().splits().stream()
                .map(DataSplit.class::cast).toList();
        var pending = new LinkedHashSet<>(expected);
        var buckets = new LinkedHashSet<Bucket>();
        try (var writer = view.newWrite(commitUser, writerId).withIOManager(io)) {
            writer.withWriteRestore(new FileSystemWriteRestore(view.coreOptions(), view.snapshotManager(),
                    view.store().newScan(), view.store().newIndexFileHandler(), snapshot.id()));
            var extractor = new FixedBucketRowKeyExtractor(view.schema());
            // The official grouping preserves per-writer creation order. Single-file reads
            // replay original records before the SDK fixed writer applies its merge semantics.
            for (var group : PostponeUtils.groupPostponeFiles(splits)) {
                for (var file : group.dataFiles()) {
                    checkInterrupted();
                    var descriptor = RawFile.of(file);
                    if (!partition.equals(group.partition()) || !pending.contains(descriptor)) {
                        throw new IllegalStateException("Postpone raw split differs from its original SDK inventory");
                    }
                    replayFile(view, snapshot, group, file, writer, extractor, buckets, io);
                    pending.remove(descriptor);
                    messages.add(rawRemoval(group, file));
                }
            }
            if (!pending.isEmpty()) {
                throw new IllegalStateException("Postpone raw split scan did not cover its original SDK inventory");
            }
            for (var bucket : fixed) buckets.add(new Bucket(bucket.partition(), bucket.bucket()));
            for (var bucket : buckets) {
                checkInterrupted();
                writer.compact(bucket.partition(), bucket.bucket(), true);
            }
            appendCompactMessages(view, writer.prepareCommit(true, Long.MAX_VALUE), messages);
        }
        return buckets.size();
    }

    private static void replayFile(FileStoreTable view, Snapshot snapshot, DataSplit group, DataFileMeta file,
            TableWriteImpl<?> writer, FixedBucketRowKeyExtractor extractor, Set<Bucket> buckets, IOManager io)
            throws Exception {
        var split = DataSplit.builder().withSnapshot(snapshot.id()).withPartition(group.partition())
                .withBucket(group.bucket()).withBucketPath(group.bucketPath()).withTotalBuckets(group.totalBuckets())
                .withDataFiles(List.of(file)).isStreaming(false).build();
        try (var reader = view.newRead().withIOManager(io).createReader(split).toCloseableIterator()) {
            while (reader.hasNext()) {
                checkInterrupted();
                var row = reader.next();
                extractor.setRecord(row);
                buckets.add(new Bucket(extractor.partition(), extractor.bucket()));
                writer.write(row);
            }
        }
    }

    private static CommitMessage rawRemoval(DataSplit original, DataFileMeta file) {
        return new CommitMessageImpl(original.partition(), original.bucket(), original.totalBuckets(),
                DataIncrement.emptyIncrement(), new CompactIncrement(List.of(file), List.of(), List.of()));
    }

    private static void appendCompactMessages(FileStoreTable view, List<CommitMessage> staged,
            List<CommitMessage> messages) {
        // The official SDK turns newly routed outputs into one COMPACT effect and
        // reconciles intermediate files consumed by the same unpublished writer.
        var outputs = new LinkedHashMap<Bucket, BucketFiles>();
        for (var message : staged) {
            var sdk = (CommitMessageImpl) message;
            var key = new Bucket(sdk.partition(), sdk.bucket());
            outputs.computeIfAbsent(key, bucket -> new BucketFiles(view.store().pathFactory()
                    .createDataFilePathFactory(bucket.partition(), bucket.bucket()), view.fileIO())).update(sdk);
        }
        outputs.forEach((bucket, files) -> messages.add(files.makeMessage(bucket.partition(), bucket.bucket())));
    }

    private static void requireCurrent(FileStoreTable table, Snapshot original) {
        var manager = table.snapshotManager();
        manager.invalidateCache();
        var observed = manager.latestSnapshot();
        if (observed == null || observed.id() != original.id() || !observed.uuid().equals(original.uuid())) {
            throw new IllegalStateException("Postpone compaction source changed during planning");
        }
    }

    private static void checkInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw new IllegalStateException("Postpone compaction was interrupted");
        }
    }
}
