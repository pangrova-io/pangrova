package org.pangrova.protocol.source;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.DeletionVectorReference;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.LsmLevelDetail;
import org.pangrova.protocol.v2.PaimonChangelogProducer;
import org.pangrova.protocol.v2.PaimonMergeEngine;
import org.pangrova.protocol.v2.PaimonMergePolicy;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.PaimonSplitDetail;
import org.pangrova.protocol.v2.PhysicalFileReference;

import java.util.HashSet;
import java.util.Locale;

/** Canonical original fixed-key MOW visible file and optional exact dependent index member. */
final class PaimonMowExactSourceFileContract {
    private static final long MAX_VECTOR_BYTES = 64L * 1024 * 1024;

    private PaimonMowExactSourceFileContract() {}

    static boolean isMow(DataSplit split) {
        return "paimon".equals(split.getConnectorId()) && split.hasFileDetail()
                && split.getFileDetail().hasPaimon()
                && split.getFileDetail().getPaimon().getReadMode() == PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY
                && split.getFileDetail().getPaimon().getDeletionVectorsEnabled()
                && !split.getFileDetail().getPaimon().getNeedsMerge();
    }

    static boolean hasSidecarRevision(DataSplit split) {
        return split.hasFileDetail() && split.getFileDetail().hasPhysicalFileScan()
                && split.getFileDetail().getPhysicalFileScan().hasDeletionVector()
                && split.getFileDetail().getPhysicalFileScan().getDeletionVector().hasExactRevision();
    }

    static void require(DataSplit split, ExactObjectRevision primary) {
        var detail = split.getFileDetail();
        var paimon = detail.getPaimon();
        var scan = detail.getPhysicalFileScan();
        PaimonExactSourceFileContract.requireScan(scan.toBuilder().clearDeletionVector().build());
        if (scan.getPhysicalRows() <= 0 || paimon.getLsmLevelsCount() != 1
                || paimon.getSnapshotId() <= 0
                || !Long.toString(paimon.getSnapshotId()).equals(split.getSourceSnapshot())
                || paimon.getBucketId() < 0 || paimon.getPrimaryKeysCount() == 0
                || split.getPartitionValuesCount() != 0
                || paimon.getPrimaryKeysList().stream().anyMatch(String::isBlank)
                || new HashSet<>(paimon.getPrimaryKeysList()).size() != paimon.getPrimaryKeysCount()
                || !paimon.equals(PaimonSplitDetail.newBuilder()
                        .setReadMode(PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY)
                        .setBucketId(paimon.getBucketId()).setSnapshotId(paimon.getSnapshotId())
                        .setDeletionVectorsEnabled(true).addAllPrimaryKeys(paimon.getPrimaryKeysList())
                        .addLsmLevels(paimon.getLsmLevels(0))
                        .setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                        .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                        .setMergePolicy(PaimonMergePolicy.getDefaultInstance()).build())) {
            throw unsupported();
        }
        var level = paimon.getLsmLevels(0);
        requireFile(split, level);
        if (scan.hasDeletionVector()) {
            requireSidecar(split, primary, scan.getDeletionVector(), scan.getPhysicalRows());
        }
    }

    private static void requireFile(DataSplit split, LsmLevelDetail level) {
        var scan = split.getFileDetail().getPhysicalFileScan();
        if (level.getLevel() <= 0 || level.getFilesCount() != 1
                || !level.equals(LsmLevelDetail.newBuilder().setLevel(level.getLevel())
                        .setTotalRecordCount(scan.getPhysicalRows()).addFiles(level.getFiles(0)).build())) {
            throw unsupported();
        }
        var file = level.getFiles(0);
        if (file.getMinSequenceNumber() < 0 || file.getMaxSequenceNumber() < file.getMinSequenceNumber()
                || !file.equals(PhysicalFileReference.newBuilder().setOpaqueLocation(split.getOpaqueLocation())
                        .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setScan(scan).setFileSize(split.getLength())
                        .setMinSequenceNumber(file.getMinSequenceNumber())
                        .setMaxSequenceNumber(file.getMaxSequenceNumber())
                        .setExactRevision(split.getExactSourceRevision()).build())) {
            throw unsupported();
        }
    }

    private static void requireSidecar(DataSplit split, ExactObjectRevision primary, DeletionVectorReference vector,
            long physicalRows) {
        if (!vector.hasExactRevision() || vector.getByteOffset() < 0 || vector.getByteLength() < 4
                || vector.getByteLength() > MAX_VECTOR_BYTES || vector.getPhysicalRows() != physicalRows
                || vector.getOpaqueLocation().equals(split.getOpaqueLocation())
                || (vector.hasCardinality() && (vector.getCardinality() < 0 || vector.getCardinality() > physicalRows))
                || !vector.getUnknownFields().asMap().isEmpty()) {
            throw unsupported();
        }
        var revision = ObjectRevisionCodec.decode(vector.getExactRevision());
        if (revision.provider() != primary.provider() || !revision.scopeSha256().equals(primary.scopeSha256())
                || vector.getByteOffset() > revision.sizeBytes()
                || vector.getByteLength() > revision.sizeBytes() - vector.getByteOffset()) {
            throw unsupported();
        }
        ExactSourceReadContract.requireCanonicalUri(vector.getOpaqueLocation(), revision);
        ExactSourceReadContract.publicationRoot(split).ifPresent(root -> StorageObjectScope.object(
                revision.provider().name().toLowerCase(Locale.ROOT), root, vector.getOpaqueLocation()));
    }

    private static IllegalArgumentException unsupported() {
        return new IllegalArgumentException("Exact Paimon MOW requires one visible immutable Parquet file "
                + "and its independently retained deletion vector, without pending merge or schema changes");
    }
}
