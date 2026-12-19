package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.ManifestEntrySerializer;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.pangrova.connector.api.compaction.CompactionPlan;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Explicit ordinary fixed-bucket sequence algorithm. Non-adjacent packing would
 * renumber rows across untouched input intervals in the actual Paimon SDK.
 * Its groups are private format metadata, not new production admission.
 */
final class PaimonFixedSequenceCompaction {
    private static final Comparator<DataFileMeta> SEQUENCE_ORDER = Comparator
            .comparingLong(DataFileMeta::minSequenceNumber).thenComparing(DataFileMeta::fileName);

    private PaimonFixedSequenceCompaction() {}

    /** A declared write-only append table has one issuing writer and independent maintenance. */
    static boolean managed(TableSchema schema) {
        if (schema.id() != 0 || !schema.primaryKeys().isEmpty() || !schema.partitionKeys().isEmpty()
                || !"true".equals(schema.options().get("write-only"))
                || !"parquet".equals(schema.options().get("file.format"))
                || schema.options().getOrDefault("bucket-key", "").isBlank()) return false;
        var options = new CoreOptions(Options.fromMap(schema.options()));
        return options.bucket() > 0 && options.writeSequenceNumberInitMode() == CoreOptions.SequenceNumberInitMode.SCAN
                && PaimonManifestClosure.ordinaryStorage(options) && PaimonManifestClosure.ordinaryCompaction(options);
    }

    /** Refuse to publish overlapping or renumbered files even if they came from a correctly named slot. */
    static void requireIntervals(PaimonManifestClosure.SegmentedSelection selected, int totalBuckets,
            Runnable checkpoint) throws IOException {
        var buckets = new java.util.HashMap<Integer, List<DataFileMeta>>();
        for (var entry : selected.physical().dataFiles().values()) {
            checkpoint.run();
            if (entry.partition().getFieldCount() != 0 || entry.totalBuckets() != totalBuckets
                    || entry.bucket() < 0 || entry.bucket() >= totalBuckets) {
                throw new IOException("Paimon fixed sequence file differs from its original bucket");
            }
            buckets.computeIfAbsent(entry.bucket(), ignored -> new ArrayList<>())
                    .add(selected.sdkFiles().get(entry.uri()));
        }
        for (var files : buckets.values()) {
            checkpoint.run();
            files.sort(SEQUENCE_ORDER);
            if (interval(files).first() != 0) {
                throw new IOException("Paimon fixed sequence bucket lost its first row interval");
            }
        }
    }

    static List<PaimonCompactionInputGroup> groups(FileStoreTable table, BinaryRow partition, int bucket,
            List<DataFileMeta> files, CompactionPlan.Budget spi, PaimonCompactionGroupBudget physical,
            Runnable checkpoint) throws IOException {
        int totalBuckets = table.coreOptions().bucket();
        var sorted = files.stream().sorted(SEQUENCE_ORDER).toList();
        var result = new ArrayList<PaimonCompactionInputGroup>();
        var segment = new ArrayList<DataFileMeta>();
        var serializer = new ManifestEntrySerializer();
        var usage = Usage.EMPTY;
        DataFileMeta previous = null;
        for (var file : sorted) {
            checkpoint.run();
            requireFileInterval(file);
            if (previous != null && previous.maxSequenceNumber() >= file.minSequenceNumber()) {
                throw new IOException("Paimon fixed sequence plan contains overlapping files");
            }
            var descriptor = PaimonCompactionMaintenance.buildDataFile(table, partition, bucket, totalBuckets, file);
            var inventory = table.fileIO() instanceof PaimonSharedObjectFileIO exact
                    ? physical.planInput(exact.retainedInventory(), List.of(descriptor), checkpoint)
                    : physical.planInput(table.fileIO(), List.of(descriptor), checkpoint);
            var cost = new Usage(1, file.fileSize(), inventory.physicalObjects(), inventory.bytes(),
                    PaimonCompactionGroupCodec.fileWireBytes(serializer, partition, bucket, totalBuckets, file));
            if (!fits(table, spi, physical, cost)) {
                throw new UnsupportedOperationException("One Paimon fixed sequence file exceeds its group budget");
            }
            var combined = usage.plus(cost);
            if ((previous != null && !adjacent(previous, file)) || !fits(table, spi, physical, combined)) {
                addSegment(result, partition, bucket, totalBuckets, segment);
                segment.clear();
                usage = Usage.EMPTY;
                combined = cost;
            }
            segment.add(file);
            usage = combined;
            previous = file;
        }
        addSegment(result, partition, bucket, totalBuckets, segment);
        return List.copyOf(result);
    }

    private static void addSegment(List<PaimonCompactionInputGroup> result, BinaryRow partition,
            int bucket, int totalBuckets, List<DataFileMeta> segment) {
        // A boundary can leave one valid ordinary file untouched. Never rewrite
        // a singleton merely to manufacture an output or pack it non-adjacently.
        if (segment.size() >= 2) {
            result.add(new PaimonCompactionInputGroup(partition, bucket, totalBuckets, segment));
        }
    }

    private record Usage(int files, long primaryBytes, int objects, long bytes, int wire) {
        private static final Usage EMPTY = new Usage(0, 0, 0, 0, 0);

        Usage plus(Usage other) {
            return new Usage(Math.addExact(files, other.files), Math.addExact(primaryBytes, other.primaryBytes),
                    Math.addExact(objects, other.objects), Math.addExact(bytes, other.bytes),
                    Math.addExact(wire, other.wire));
        }
    }

    private static boolean fits(FileStoreTable table, CompactionPlan.Budget spi,
            PaimonCompactionGroupBudget physical, Usage usage) {
        // Original page constructor performs exact cursor checks. Reserve the maximum
        // ASCII ordinal + separator + SHA-256 for both cursors here, so any selected
        // segment can fit an independently reopened page, not just the first.
        final int cursorBytes = 2 * (19 + 1 + 64);
        long reference = PaimonCompactionGroupCodec.referenceBytes(usage.wire());
        long target = table.coreOptions().targetFileSize(false);
        return usage.files() <= Math.min(PaimonCompactionStageMessage.MAX_FILES, spi.maxInputFilesPerGroup())
                && usage.primaryBytes() <= table.coreOptions().compactionFileSize(false)
                && usage.objects() <= physical.maxInputObjects()
                && usage.bytes() <= Math.min(physical.maxInputBytes(), spi.maxInputBytesPerGroup())
                && usage.bytes() <= spi.maxWorkingSetBytesPerGroup()
                && target <= spi.maxWorkingSetBytesPerGroup() / usage.files()
                && reference <= spi.maxReferenceBytesPerGroup()
                && reference + cursorBytes <= spi.maxReferenceBytesPerPage();
    }

    static CommitMessage rewrite(BaseAppendFileStoreWrite append, BinaryRow partition, int bucket, int totalBuckets,
            List<DataFileMeta> files) throws Exception {
        interval(files);
        var output = append.compactRewrite(partition, bucket, null, files);
        return checked(files, new CommitMessageImpl(partition, bucket, totalBuckets, DataIncrement.emptyIncrement(),
                new CompactIncrement(files, output, List.of(), List.of(), List.of())));
    }

    /** Validate both live SDK output and reopened official receipt metadata. */
    static CommitMessage checked(List<DataFileMeta> planned, CommitMessage message) throws IOException {
        if (!(message instanceof CommitMessageImpl actual)
                || !actual.compactIncrement().compactBefore().equals(planned)) {
            throw new IOException("Paimon fixed sequence rewrite differs from its ordered original cohort");
        }
        var before = interval(planned);
        var after = interval(actual.compactIncrement().compactAfter());
        if (!before.equals(after)) {
            throw new IOException("Paimon fixed sequence rewrite changed its original sequence interval");
        }
        return message;
    }

    private record Interval(long first, long last) {}

    private static Interval interval(List<DataFileMeta> files) throws IOException {
        if (files.isEmpty()) throw new IOException("Paimon fixed sequence interval is empty");
        DataFileMeta previous = null;
        for (var file : files) {
            requireFileInterval(file);
            if (previous != null && !adjacent(previous, file)) {
                throw new IOException("Paimon fixed sequence cohort is not contiguous");
            }
            previous = file;
        }
        return new Interval(files.get(0).minSequenceNumber(), previous.maxSequenceNumber());
    }

    private static void requireFileInterval(DataFileMeta file) throws IOException {
        long first = file.minSequenceNumber();
        long last = file.maxSequenceNumber();
        if (first < 0 || last < first || file.rowCount() <= 0 || last - first != file.rowCount() - 1) {
            throw new IOException("Paimon fixed sequence file has no exact row interval");
        }
    }

    private static boolean adjacent(DataFileMeta previous, DataFileMeta next) {
        return previous.maxSequenceNumber() != Long.MAX_VALUE
                && previous.maxSequenceNumber() + 1 == next.minSequenceNumber();
    }
}
