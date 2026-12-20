package org.pangrova.protocol.source;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.LsmLevelDetail;
import org.pangrova.protocol.v2.PaimonChangelogProducer;
import org.pangrova.protocol.v2.PaimonMergeEngine;
import org.pangrova.protocol.v2.PaimonMergePolicy;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.PaimonSplitDetail;
import org.pangrova.protocol.v2.PartitionValue;
import org.pangrova.protocol.v2.PhysicalFileReference;
import org.pangrova.protocol.v2.PhysicalFileScanDetail;
import org.pangrova.protocol.v2.SchemaEvolution;
import org.pangrova.protocol.v2.TypedValue;

/** Canonical private retained Paimon raw-file cohort; no reader or retained owner is granted here. */
final class PaimonExactSourceFileContract {
    private PaimonExactSourceFileContract() {}

    static void requireShape(DataSplit split, ExactObjectRevision revision) {
        var detail = split.getFileDetail();
        var paimon = detail.getPaimon();
        var scan = detail.getPhysicalFileScan();
        if (!split.hasFileDetail() || !detail.hasPaimon() || !detail.hasPhysicalFileScan()
                || split.getStartOffset() != 0 || split.getLength() <= 0
                || revision.sizeBytes() != split.getLength()
                || !split.getDataObjectId().equals(split.getOpaqueLocation())
                || !detail.equals(FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                        .setPaimon(paimon).setPhysicalFileScan(scan).build())) {
            throw unsupported();
        }
        if (PaimonMowExactSourceFileContract.isMow(split)) {
            PaimonMowExactSourceFileContract.require(split, revision);
            return;
        }
        if (PaimonMergeExactSourceFileContract.isMerge(split)) {
            PaimonMergeExactSourceFileContract.require(split, revision);
        } else {
            requireScan(scan);
            requireAppend(split, paimon);
            requireSingleFile(split, scan, paimon.getLsmLevels(0));
            requirePartitions(split);
        }
    }

    static void requireScan(PhysicalFileScanDetail scan) {
        if (scan.getPhysicalRows() < 0 || scan.getFileSchemaId() < 0
                || !scan.equals(PhysicalFileScanDetail.newBuilder().setPhysicalRows(scan.getPhysicalRows())
                        .setRowStart(0).setRowEnd(scan.getPhysicalRows()).setFileSchemaId(scan.getFileSchemaId())
                        .setSchemaEvolution(SchemaEvolution.getDefaultInstance()).build())) {
            throw unsupported();
        }
    }

    private static void requireAppend(DataSplit split, PaimonSplitDetail paimon) {
        if (paimon.getSnapshotId() <= 0 || !Long.toString(paimon.getSnapshotId()).equals(split.getSourceSnapshot())
                || paimon.getLsmLevelsCount() != 1
                || !paimon.equals(PaimonSplitDetail.newBuilder().setReadMode(PaimonReadMode.PAIMON_READ_MODE_APPEND)
                        .setBucketId(paimon.getBucketId()).setSnapshotId(paimon.getSnapshotId())
                        .setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                        .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                        .setMergePolicy(PaimonMergePolicy.getDefaultInstance()).addLsmLevels(paimon.getLsmLevels(0))
                        .build())) {
            throw unsupported();
        }
    }

    private static void requireSingleFile(DataSplit split, PhysicalFileScanDetail scan, LsmLevelDetail level) {
        if (level.getLevel() < 0 || level.getFilesCount() != 1
                || !level.equals(LsmLevelDetail.newBuilder().setLevel(level.getLevel())
                        .setTotalRecordCount(scan.getPhysicalRows()).addFiles(level.getFiles(0)).build())) {
            throw unsupported();
        }
        var file = level.getFiles(0);
        if (file.getMinSequenceNumber() < 0 || file.getMaxSequenceNumber() < file.getMinSequenceNumber()
                || !file.equals(PhysicalFileReference.newBuilder().setOpaqueLocation(split.getOpaqueLocation())
                        .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setScan(scan).setFileSize(split.getLength())
                        .setMinSequenceNumber(file.getMinSequenceNumber())
                        .setMaxSequenceNumber(file.getMaxSequenceNumber()).build())) {
            throw unsupported();
        }
    }

    private static void requirePartitions(DataSplit split) {
        String previous = null;
        for (var value : split.getPartitionValuesList()) {
            String column = value.getColumnName();
            var typed = value.getValue();
            if (column.isBlank() || (previous != null && Utf8Order.compareUnsigned(previous, column) >= 0)
                    || !value.equals(PartitionValue.newBuilder().setColumnName(column)
                            .setValue(TypedValue.newBuilder()
                                    .setType(LogicalType.newBuilder().setCanonicalSql("VARCHAR"))
                                    .setStringValue(typed.getStringValue())).build())) {
                throw unsupported();
            }
            previous = column;
        }
    }

    private static IllegalArgumentException unsupported() {
        return new IllegalArgumentException("Exact Paimon source requires its whole append-only Parquet file "
                + "without schema changes, merge, deletes or dependent sidecars");
    }
}
