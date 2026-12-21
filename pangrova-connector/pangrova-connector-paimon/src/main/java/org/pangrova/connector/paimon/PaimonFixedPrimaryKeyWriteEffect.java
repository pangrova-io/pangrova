package org.pangrova.connector.paimon;

import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.utils.SerializationUtils;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Exact official fixed primary-key INSERT evidence; no new storage or task authority. */
final class PaimonFixedPrimaryKeyWriteEffect {
    private PaimonFixedPrimaryKeyWriteEffect() {}

    static boolean supportsInsert(TableSchema schema) {
        return PaimonFixedPrimaryKeyCompaction.supports(schema)
                && new CoreOptions(Options.fromMap(schema.options())).writeSequenceNumberInitMode()
                        == CoreOptions.SequenceNumberInitMode.SCAN;
    }

    static boolean writeOnlyMow(TableSchema schema) {
        var options = schema.options();
        var core = new CoreOptions(Options.fromMap(options));
        return "true".equals(options.get("write-only"))
                && "true".equals(options.get("deletion-vectors.enabled"))
                && "false".equals(options.get("deletion-vectors.merge-on-read"))
                && !core.indexFileInDataFileDir() && PaimonRetainedMowScan.supports(schema)
                && core.writeSequenceNumberInitMode() == CoreOptions.SequenceNumberInitMode.SCAN;
    }

    /** The SDK can add a runtime path. Only the path-free enrolled S3 seed may authorize a new write. */
    static boolean managedLookupMor(TableSchema schema, String uri) {
        return "s3".equals(java.net.URI.create(uri).getScheme()) && !schema.options().containsKey("path")
                && writeOnlyLookupMor(schema);
    }

    private static boolean writeOnlyLookupMor(TableSchema schema) {
        var options = schema.options();
        if (schema.id() != 0 || !"lookup".equals(options.get("changelog-producer"))
                || !"true".equals(options.get("write-only"))
                || !"true".equals(options.get("deletion-vectors.enabled"))
                || !"true".equals(options.get("deletion-vectors.merge-on-read"))
                || !"false".equals(options.get(CoreOptions.INDEX_FILE_IN_DATA_FILE_DIR.key()))
                || !"parquet".equals(options.get("file.format"))) return false;
        var core = new CoreOptions(Options.fromMap(options));
        return !core.batchScanSkipLevel0() && PaimonManifestClosure.supportsLookupMor(schema)
                && core.writeSequenceNumberInitMode() == CoreOptions.SequenceNumberInitMode.SCAN;
    }

    static boolean supportsIssuedInsert(TableSchema schema) {
        return supportsInsert(schema) || writeOnlyMow(schema) || writeOnlyLookupMor(schema);
    }

    static void requireInsertSchema(TableSchema schema) throws IOException {
        if (!supportsIssuedInsert(schema)) {
            throw new IOException("Paimon primary-key INSERT differs from its qualified SDK declaration");
        }
    }

    static Map<Integer, Long> parentSequences(FileStoreTable table, Optional<Snapshot> parent,
            FileIO retained, Runnable checkpoint) throws IOException {
        requireInsertSchema(table.schema());
        if (parent.isEmpty()) return Map.of();
        var snapshot = parent.orElseThrow();
        if (writeOnlyLookupMor(table.schema())) {
            var selected = PaimonManifestClosure.inspectLookupMor(
                    table, snapshot, retained, PaimonManifestClosure.Budget.maximum(), checkpoint);
            return mowSequences(table, snapshot, selected.data(), checkpoint);
        }
        if (writeOnlyMow(table.schema())) {
            var inventory = PaimonManifestClosure.inspectFixedMowSelection(table, snapshot,
                    retained, PaimonManifestClosure.Budget.maximum(), checkpoint);
            return mowSequences(table, snapshot, inventory, checkpoint);
        }
        var selected = PaimonManifestClosure.inspectFixedPrimaryKeySelection(table, snapshot,
                retained, PaimonManifestClosure.Budget.maximum(), checkpoint);
        return verifiedParentSequences(table, snapshot, selected, checkpoint);
    }

    /** Pending level-zero files are invisible to scans but still advance the bucket sequence. */
    static Map<Integer, Long> mowSequences(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.MowSelection selected, Runnable checkpoint) throws IOException {
        selected.requireOriginal(table, parent);
        var result = new HashMap<Integer, Long>();
        for (var bucket : selected.buckets().entrySet()) {
            for (var file : bucket.getValue()) {
                checkpoint.run();
                result.merge(bucket.getKey(), selected.sdkFiles().get(file.uri()).maxSequenceNumber(), Math::max);
            }
        }
        return Map.copyOf(result);
    }

    /** Project sequence bounds from the exact complete parent groups; write admission is checked separately. */
    static Map<Integer, Long> verifiedParentSequences(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.FixedPrimaryKeySelection selected, Runnable checkpoint) throws IOException {
        selected.requireOriginal(table, parent);
        var result = new HashMap<Integer, Long>();
        for (var bucket : selected.bucketIds()) {
            for (var file : selected.completeBucket(bucket)) {
                checkpoint.run();
                result.merge(bucket, file.maxSequenceNumber(), Math::max);
            }
        }
        return Map.copyOf(result);
    }

    static long physicalRows(List<DataFileMeta> files, long schema, long priorMax, long inputRows)
            throws IOException {
        return physicalRows(files, schema, priorMax, inputRows, PaimonFixedWriteMode.PRIMARY_KEY_INSERT);
    }

    static long physicalRows(List<DataFileMeta> files, long schema, long priorMax, long inputRows,
            PaimonFixedWriteMode mode) throws IOException {
        if (priorMax < -1 || inputRows <= 0 || files.isEmpty()) {
            throw new IOException("Paimon primary-key INSERT needs its original nonempty bucket input");
        }
        long maximum = Math.addExact(priorMax, inputRows);
        long physical = 0;
        for (var file : files) {
            PaimonIssuedMessage.requireFile(file, schema, mode);
            if (file.level() != 0 || file.minSequenceNumber() <= priorMax
                    || file.maxSequenceNumber() < file.minSequenceNumber() || file.maxSequenceNumber() > maximum
                    || file.minKey() == null || file.maxKey() == null) {
                throw new IOException("Paimon primary-key INSERT sequence or key metadata differs from its parent");
            }
            physical = Math.addExact(physical, file.rowCount());
        }
        if (physical > inputRows) throw new IOException("Paimon primary-key physical output exceeds input count");
        return physical;
    }

    /** Read solely the actual SDK-authored new group; the accepted historical parent is not counted twice. */
    static PaimonFixedWorkerWriteReceipt.PrimaryKeyEffect inspect(FileStoreTable table, CommitMessageImpl message,
            long parentSnapshot, long priorMax, long inputRows, long maxRowBytes) throws IOException {
        return inspect(table, message, parentSnapshot, priorMax, inputRows, maxRowBytes,
                PaimonFixedWriteMode.PRIMARY_KEY_INSERT);
    }

    static PaimonFixedWorkerWriteReceipt.PrimaryKeyEffect inspect(FileStoreTable table, CommitMessageImpl message,
            long parentSnapshot, long priorMax, long inputRows, long maxRowBytes,
            PaimonFixedWriteMode mode) throws IOException {
        boolean mutation = mode != PaimonFixedWriteMode.PRIMARY_KEY_INSERT;
        if (!supportsIssuedInsert(table.schema()) || maxRowBytes <= 0
                || (mutation && (parentSnapshot <= 0 || !supportsInsert(table.schema())))) {
            throw new IOException("Paimon primary-key INSERT needs its original bounded SDK reader");
        }
        var files = message.newFilesIncrement().newFiles();
        long physical = physicalRows(files, table.schema().id(), priorMax, inputRows, mode);
        var path = table.store().pathFactory().createDataFilePathFactory(message.partition(), message.bucket());
        var split = DataSplit.builder().withSnapshot(Math.max(1, parentSnapshot)).withPartition(message.partition())
                .withBucket(message.bucket()).withTotalBuckets(message.totalBuckets())
                .withBucketPath(path.parent().toString())
                .withDataFiles(files).rawConvertible(false).isStreaming(false).build();
        var serializer = new InternalRowSerializer(table.rowType());
        var digest = Sha256Digests.sha256();
        long logical = 0;
        var sdkRead = table.newReadBuilder().newRead();
        if (mutation) {
            if (!(sdkRead instanceof org.apache.paimon.table.source.InnerTableRead inner)) {
                throw new IOException("Official Paimon primary-key reader does not expose tombstones");
            }
            sdkRead = inner.forceKeepDelete();
        }
        var expected = mode == PaimonFixedWriteMode.PRIMARY_KEY_DELETE ? org.apache.paimon.types.RowKind.DELETE
                : org.apache.paimon.types.RowKind.INSERT;
        try (var reader = sdkRead.createReader(split);
                var output = new DataOutputStream(new DigestOutputStream(OutputStream.nullOutputStream(), digest))) {
            for (var batch = reader.readBatch(); batch != null; batch = reader.readBatch()) {
                try {
                    for (var row = batch.next(); row != null; row = batch.next()) {
                        if (logical == physical || !(mode == PaimonFixedWriteMode.PRIMARY_KEY_MERGE
                                ? List.of(org.apache.paimon.types.RowKind.INSERT,
                                        org.apache.paimon.types.RowKind.DELETE,
                                        org.apache.paimon.types.RowKind.UPDATE_AFTER).contains(row.getRowKind())
                                : row.getRowKind() == expected)) {
                            throw new IOException(
                                    "Paimon primary-key logical new group differs from its original operation");
                        }
                        var binary = serializer.toBinaryRow(row);
                        if (binary.getSizeInBytes() > maxRowBytes) {
                            throw new IOException("Paimon primary-key logical proof exceeds the original row bound");
                        }
                        byte[] bytes = SerializationUtils.serializeBinaryRow(binary);
                        output.writeInt(bytes.length);
                        output.write(bytes);
                        logical++;
                    }
                } finally {
                    batch.releaseBatch();
                }
            }
        }
        if (mode == PaimonFixedWriteMode.PRIMARY_KEY_DELETE && logical != inputRows) {
            throw new IOException("Paimon primary-key DELETE lost or duplicated original matched rows");
        }
        return new PaimonFixedWorkerWriteReceipt.PrimaryKeyEffect(priorMax, inputRows, physical, logical,
                HexFormat.of().formatHex(digest.digest()));
    }
}
