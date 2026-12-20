package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestEntrySerializer;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.utils.SerializationUtils;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.PaimonFixedIssuedOutputs;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/**
 * Exact official SDK proof for the first fixed primary-key compaction cohort.
 * A logical merge can discard superseded records; physical row counts are not a
 * proof of conservation. This does not publish, reserve or qualify a Worker.
 */
final class PaimonFixedPrimaryKeyCompaction {
    private static final int MAX_DESCRIPTOR_BYTES = 1024 * 1024;

    private PaimonFixedPrimaryKeyCompaction() {}

    static boolean supports(FileStoreTable table) {
        return table.bucketMode() == BucketMode.HASH_FIXED && supports(table.schema());
    }

    static boolean supports(org.apache.paimon.schema.TableSchema schema) {
        org.apache.paimon.schema.SchemaValidation.validateTableSchema(schema);
        var options = new CoreOptions(org.apache.paimon.options.Options.fromMap(schema.options()));
        return (schema.id() == 0 || schema.id() == 1) && options.bucket() > 0
                && options.bucket() <= PaimonFixedIssuedOutputs.MAX_SLOTS
                && schema.partitionKeys().isEmpty() && !schema.primaryKeys().isEmpty()
                && options.mergeEngine() == CoreOptions.MergeEngine.DEDUPLICATE
                && options.sequenceField().isEmpty() && !options.snapshotSequenceOrdering() && !options.ignoreDelete()
                && "parquet".equals(schema.options().getOrDefault("file.format", "parquet"))
                && PaimonManifestClosure.ordinaryCompaction(options)
                && PaimonManifestClosure.ordinaryStorage(options)
                && PaimonManifestClosure.ordinarySchema(schema.logicalRowType());
    }

    record PlannedSelection(PaimonManifestClosure.FixedPrimaryKeySelection inventory,
            List<PaimonCompactionInputGroup> groups) {
        PlannedSelection { groups = List.copyOf(groups); }
    }

    /** Metadata-only V2 complete group planning under the original append planner's unchanged hard bounds. */
    static PlannedSelection plan(FileStoreTable table, Snapshot parent, Runnable checkpoint) throws IOException {
        if (!supports(table)) throw new IOException("Fixed primary-key compaction lacks its original SDK cohort");
        int limit = PaimonOrdinaryAppendCompactionPlan.maximumPlanningFiles(table);
        var inventory = PaimonManifestClosure.inspectFixedPrimaryKeySelection(table, parent, table.fileIO(),
                PaimonOrdinaryAppendCompactionPlan.manifestBudget(limit), checkpoint);
        if (inventory.physical().dataFiles().size() > limit) {
            throw new IOException("Fixed primary-key plan exceeds the original bounded SDK cohort");
        }
        var buckets = new java.util.TreeSet<>(inventory.bucketIds());
        var groups = new java.util.ArrayList<PaimonCompactionInputGroup>();
        for (int bucket : buckets) {
            checkpoint.run();
            var files = inventory.completeBucket(bucket);
            if (files.size() < 2) continue;
            long bytes = files.stream().mapToLong(DataFileMeta::fileSize).reduce(0, Math::addExact);
            if (files.size() > PaimonCompactionStageMessage.MAX_FILES
                    || bytes > table.coreOptions().compactionFileSize(false)) {
                throw new IOException("Fixed primary-key bucket exceeds one original complete group");
            }
            groups.add(new PaimonCompactionInputGroup(
                    BinaryRow.EMPTY_ROW, bucket, table.coreOptions().bucket(), files));
        }
        checkpoint.run();
        return new PlannedSelection(inventory, groups);
    }

    record LogicalRows(long count, String digest) {}

    record Effects(List<DataFileMeta> before, List<DataFileMeta> after) {
        Effects {
            before = List.copyOf(before);
            after = List.copyOf(after);
        }
    }

    record Verified(LogicalRows rows, Effects effects) {}

    /** The exact SDK descriptor retains key bounds, sequence interval, level and immutable file identity. */
    static String descriptor(FileStoreTable table, BinaryRow partition, int bucket, int totalBuckets,
            DataFileMeta file) throws IOException {
        if (!supports(table) || partition.getFieldCount() != 0 || totalBuckets != table.coreOptions().bucket()
                || bucket < 0 || bucket >= totalBuckets) {
            throw new IOException("Fixed primary-key descriptor differs from its original bucket");
        }
        requireFile(table, file);
        var entry = ManifestEntry.create(FileKind.ADD, partition.copy(), bucket, totalBuckets, file.copyWithoutStats());
        byte[] wire = new ManifestEntrySerializer().serializeToBytes(entry);
        if (wire.length <= 0 || wire.length > MAX_DESCRIPTOR_BYTES) {
            throw new IOException("Fixed primary-key compaction descriptor exceeds the original metadata bound");
        }
        return Sha256Digests.sha256Hex(wire);
    }

    private static void requireFile(FileStoreTable table, DataFileMeta file) throws IOException {
        int keys = table.schema().trimmedPrimaryKeys().size();
        // Manifest closure has already opened and proved each prior schema against this same retained view.
        boolean historical = table.schema().id() == 1 && file.schemaId() == 0
                && table.location().toString().startsWith("s3://");
        if (!"parquet".equals(file.fileFormat()) || (!historical && file.schemaId() != table.schema().id())
                || file.fileSize() <= 0 || file.rowCount() <= 0 || file.level() < 0
                || file.minSequenceNumber() < 0 || file.maxSequenceNumber() < file.minSequenceNumber()
                || file.minKey() == null || file.maxKey() == null
                || file.minKey().getFieldCount() != keys || file.maxKey().getFieldCount() != keys) {
            throw new IOException("Fixed primary-key file differs from its original SDK key and sequence layout");
        }
        requireRowLayout(file);
    }

    private static void requireRowLayout(DataFileMeta file) throws IOException {
        if (file.firstRowId() != null || file.externalPath().isPresent()
                || !PaimonManifestClosure.localName(file.fileName())
                || (file.writeCols() != null && !file.writeCols().isEmpty())
                || (file.writeColsSequences() != null && file.writeColsSequences().length != 0)
                || file.deleteRowCount().orElse(0L) < 0 || file.deleteRowCount().orElse(0L) > file.rowCount()
                || file.extraFiles().size() >= PaimonManifestClosure.Budget.MAX_OBJECTS
                || !file.extraFiles().stream().allMatch(PaimonManifestClosure::localName)) {
            throw new IOException("Fixed primary-key file effects exceed the original cohort");
        }
    }

    /**
     * Verify a nonempty, completely rewritten original bucket with the SDK's
     * own logical merge reader. Reused/promoted physical files and empty
     * outputs remain outside this first cohort. The caller owns all I/O limits.
     */
    static Verified verify(FileStoreTable table, Snapshot parent, BinaryRow partition, int bucket,
            PaimonManifestClosure.FixedPrimaryKeySelection selected, CommitMessage message,
            IOManager io, long maxRowBytes, Runnable checkpoint) throws IOException {
        if (maxRowBytes <= 0) throw new IOException("Fixed primary-key logical proof needs an explicit row bound");
        var effects = inspectEffects(table, parent, partition, bucket, selected, message, checkpoint);
        long maxRows = 0;
        for (var file : effects.before()) maxRows = Math.addExact(maxRows, file.rowCount());
        var oldRows = logical(table, parent.id(), partition, bucket, effects.before(), io,
                maxRows, maxRowBytes, checkpoint);
        var newRows = logical(table, parent.id(), partition, bucket, effects.after(), io,
                maxRows, maxRowBytes, checkpoint);
        if (!oldRows.equals(newRows)) {
            throw new IOException("Fixed primary-key SDK compact changed the original logical rows");
        }
        checkpoint.run();
        return new Verified(oldRows, effects);
    }

    /** Independent structural effect proof; does not read row data or establish a Worker execution. */
    static Effects inspectEffects(FileStoreTable table, Snapshot parent, BinaryRow partition, int bucket,
            PaimonManifestClosure.FixedPrimaryKeySelection selected, CommitMessage message, Runnable checkpoint)
            throws IOException {
        selected.requireOriginal(table, parent);
        var expected = selected.completeBucket(bucket);
        if (!supports(table) || parent.schemaId() != table.schema().id() || parent.version() != 3
                || partition.getFieldCount() != 0 || bucket < 0 || bucket >= table.coreOptions().bucket()
                || expected.size() < 2 || expected.size() > PaimonCompactionStageMessage.MAX_FILES) {
            throw new IOException("Fixed primary-key compaction requires its bounded original complete bucket");
        }
        checkpoint.run();
        int totalBuckets = table.coreOptions().bucket();
        var compact = requireMessage(parent, partition, bucket, totalBuckets, message);
        var effects = compact.compactIncrement();
        var original = descriptors(table, partition, bucket, totalBuckets, expected, checkpoint);
        var before = descriptors(table, partition, bucket, totalBuckets, effects.compactBefore(), checkpoint);
        if (!original.equals(before)) throw new IOException("Fixed primary-key SDK inputs differ from the whole group");
        var layout = table.store().pathFactory().createDataFilePathFactory(partition, bucket);
        Set<String> oldObjects = objects(layout, expected, checkpoint);
        Set<String> newObjects = objects(layout, effects.compactAfter(), checkpoint);
        if (!java.util.Collections.disjoint(oldObjects, newObjects)) {
            throw new IOException("Fixed primary-key reused or promoted files are not qualified for new output");
        }
        if (effects.compactAfter().stream().anyMatch(file -> file.schemaId() != table.schema().id())) {
            throw new IOException("Paimon compact output must use the selected declaration");
        }
        descriptors(table, partition, bucket, totalBuckets, effects.compactAfter(), checkpoint);
        checkpoint.run();
        return new Effects(effects.compactBefore(), effects.compactAfter());
    }

    private static CommitMessageImpl requireMessage(Snapshot parent, BinaryRow partition, int bucket, int total,
            CommitMessage message) throws IOException {
        if (!(message instanceof CommitMessageImpl compact) || !compact.newFilesIncrement().isEmpty()
                || !partition.equals(compact.partition()) || compact.bucket() != bucket
                || !java.util.Objects.equals(total, compact.totalBuckets())
                || (compact.checkFromSnapshot() != null && compact.checkFromSnapshot() != parent.id())) {
            throw new IOException("Fixed primary-key compact message differs from original SDK ownership");
        }
        var effect = compact.compactIncrement();
        if (effect.compactBefore().size() < 2 || effect.compactBefore().size() > PaimonCompactionStageMessage.MAX_FILES
                || effect.compactAfter().isEmpty()
                || effect.compactAfter().size() > PaimonCompactionStageMessage.MAX_FILES
                || !effect.changelogFiles().isEmpty() || !effect.newIndexFiles().isEmpty()
                || !effect.deletedIndexFiles().isEmpty()) {
            throw new IOException("Fixed primary-key compact message contains unsupported physical effects");
        }
        return compact;
    }

    private static java.util.Map<String, String> descriptors(FileStoreTable table, BinaryRow partition, int bucket,
            int total, List<DataFileMeta> files, Runnable checkpoint) throws IOException {
        var result = new HashMap<String, String>();
        for (var file : files) {
            checkpoint.run();
            if (result.putIfAbsent(file.fileName(), descriptor(table, partition, bucket, total, file)) != null) {
                throw new IOException("Fixed primary-key compact group repeats an original file");
            }
        }
        return result;
    }

    private static Set<String> objects(DataFilePathFactory layout, List<DataFileMeta> files, Runnable checkpoint)
            throws IOException {
        if (layout.isExternalPath()) throw new IOException("Fixed primary-key compaction requires local owned layout");
        var result = new HashSet<String>();
        long pathBytes = 0;
        for (var file : files) {
            for (var path : file.collectFiles(layout)) {
                checkpoint.run();
                long encodedPath = path.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
                pathBytes = Math.addExact(pathBytes, encodedPath);
                if (pathBytes > PaimonManifestClosure.Budget.MAX_PATH_BYTES
                        || result.size() >= PaimonManifestClosure.Budget.MAX_OBJECTS || !result.add(path.toString())) {
                    throw new IOException("Fixed primary-key exact aligned object set exceeds its original bounds");
                }
            }
        }
        return result;
    }

    private static LogicalRows logical(FileStoreTable table, long snapshot, BinaryRow partition, int bucket,
            List<DataFileMeta> files, IOManager io, long maxRows, long maxRowBytes, Runnable checkpoint)
            throws IOException {
        return logical(table, snapshot, partition, bucket, files, null, io, maxRows, maxRowBytes, checkpoint);
    }

    /** Uses the official logical merge reader with aligned deletion vectors from the same immutable inventory. */
    static LogicalRows logical(FileStoreTable table, long snapshot, BinaryRow partition, int bucket,
            List<DataFileMeta> files, List<org.apache.paimon.table.source.DeletionFile> deletionVectors,
            IOManager io, long maxRows, long maxRowBytes, Runnable checkpoint) throws IOException {
        if (deletionVectors != null && deletionVectors.size() != files.size()) {
            throw new IOException("Paimon logical proof requires a complete aligned deletion-vector roster");
        }
        var path = table.store().pathFactory().createDataFilePathFactory(partition, bucket).parent();
        var descriptor = DataSplit.builder().withSnapshot(snapshot).withPartition(partition).withBucket(bucket)
                .withTotalBuckets(table.coreOptions().bucket()).withBucketPath(path.toString())
                .withDataFiles(files).rawConvertible(false).isStreaming(false);
        if (deletionVectors != null) descriptor.withDataDeletionFiles(deletionVectors);
        var split = descriptor.build();
        var serializer = new InternalRowSerializer(table.rowType());
        var digest = Sha256Digests.sha256();
        long count = 0;
        try (var reader = table.newReadBuilder().newRead().withIOManager(io).createReader(split);
                var output = new DataOutputStream(new DigestOutputStream(OutputStream.nullOutputStream(), digest))) {
            for (var batch = reader.readBatch(); batch != null; batch = reader.readBatch()) {
                try {
                    for (var row = batch.next(); row != null; row = batch.next()) {
                        checkpoint.run();
                        var binary = serializer.toBinaryRow(row);
                        if (deletionVectors != null) {
                            if (!row.getRowKind().isAdd()) {
                                throw new IOException("MOW logical proof returned a non-visible mutation row");
                            }
                            binary = binary.copy();
                            binary.setRowKind(org.apache.paimon.types.RowKind.INSERT);
                        }
                        if (count == maxRows || binary.getSizeInBytes() > maxRowBytes) {
                            throw new IOException("Fixed primary-key logical proof exceeds its original read bounds");
                        }
                        byte[] bytes = SerializationUtils.serializeBinaryRow(binary);
                        output.writeInt(bytes.length);
                        output.write(bytes);
                        count++;
                    }
                } finally {
                    batch.releaseBatch();
                }
            }
        }
        return new LogicalRows(count, HexFormat.of().formatHex(digest.digest()));
    }
}
