package org.pangrova.protocol.source;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.DataSplit;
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
import java.util.Set;

/** The admitted first fixed-bucket primary-key merge shape; the original retained owner proves membership. */
final class PaimonMergeExactSourceFileContract {
    private static final int MAX_MEMBERS = 256;

    private PaimonMergeExactSourceFileContract() {}

    static boolean isMerge(DataSplit split) {
        return "paimon".equals(split.getConnectorId()) && split.hasFileDetail()
                && split.getFileDetail().hasPaimon()
                && split.getFileDetail().getPaimon().getReadMode() == PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY
                && split.getFileDetail().getPaimon().getNeedsMerge();
    }

    static boolean hasMemberRevisions(DataSplit split) {
        return split.hasFileDetail() && split.getFileDetail().hasPaimon()
                && split.getFileDetail().getPaimon().getLsmLevelsList().stream()
                        .anyMatch(level -> level.getFilesList().stream()
                                .anyMatch(file -> file.hasExactRevision() || file.hasScan()
                                        && file.getScan().hasDeletionVector()
                                        && file.getScan().getDeletionVector().hasExactRevision()));
    }

    static void require(DataSplit split, ExactObjectRevision primary) {
        var detail = split.getFileDetail();
        var paimon = detail.getPaimon();
        requireGroup(split, paimon);
        Set<String> locations = new HashSet<>();
        int previousLevel = Integer.MAX_VALUE;
        for (var level : paimon.getLsmLevelsList()) {
            if (level.getLevel() < 0 || level.getLevel() >= previousLevel || level.getFilesCount() == 0
                    || level.getFilesCount() > MAX_MEMBERS - locations.size()) throw unsupported();
            requireLevel(split, primary, level, locations);
            previousLevel = level.getLevel();
        }
        var first = paimon.getLsmLevels(0).getFiles(0);
        if (!first.getOpaqueLocation().equals(split.getOpaqueLocation())
                || !first.getScan().equals(detail.getPhysicalFileScan())
                || !first.getExactRevision().equals(split.getExactSourceRevision())) {
            throw unsupported();
        }
    }

    private static void requireGroup(DataSplit split, PaimonSplitDetail paimon) {
        if (paimon.getSnapshotId() <= 0 || !Long.toString(paimon.getSnapshotId()).equals(split.getSourceSnapshot())
                || paimon.getBucketId() < 0 || paimon.getPrimaryKeysCount() == 0
                || paimon.getLsmLevelsCount() == 0 || paimon.getLsmLevelsCount() > MAX_MEMBERS
                || split.getPartitionValuesCount() != 0
                || paimon.getPrimaryKeysList().stream().anyMatch(String::isBlank)
                || new HashSet<>(paimon.getPrimaryKeysList()).size() != paimon.getPrimaryKeysCount()
                || !paimon.equals(PaimonSplitDetail.newBuilder()
                        .setReadMode(PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY)
                        .setBucketId(paimon.getBucketId()).setSnapshotId(paimon.getSnapshotId()).setNeedsMerge(true)
                        .addAllPrimaryKeys(paimon.getPrimaryKeysList()).addAllLsmLevels(paimon.getLsmLevelsList())
                        .setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                        .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                        .setMergePolicy(PaimonMergePolicy.getDefaultInstance()).build())) {
            throw unsupported();
        }
    }

    private static void requireLevel(DataSplit split, ExactObjectRevision primary, LsmLevelDetail level,
            Set<String> locations) {
        PhysicalFileReference previous = null;
        long rows = 0;
        for (var file : level.getFilesList()) {
            requireFile(split, primary, file);
            if (!locations.add(file.getOpaqueLocation()) || (previous != null && compare(previous, file) >= 0)) {
                throw unsupported();
            }
            rows = Math.addExact(rows, file.getScan().getPhysicalRows());
            previous = file;
        }
        if (!level.equals(LsmLevelDetail.newBuilder().setLevel(level.getLevel()).setTotalRecordCount(rows)
                .addAllFiles(level.getFilesList()).build())) {
            throw unsupported();
        }
    }

    private static void requireFile(DataSplit split, ExactObjectRevision primary, PhysicalFileReference file) {
        if (!file.hasExactRevision() || !file.hasScan() || file.getFileSize() <= 0
                || file.getScan().getPhysicalRows() <= 0
                || file.getScan().getFileSchemaId() != split.getFileDetail().getPhysicalFileScan().getFileSchemaId()
                || file.getMinSequenceNumber() < 0 || file.getMaxSequenceNumber() < file.getMinSequenceNumber()
                || !file.equals(PhysicalFileReference.newBuilder().setOpaqueLocation(file.getOpaqueLocation())
                        .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setScan(file.getScan())
                        .setFileSize(file.getFileSize()).setMinSequenceNumber(file.getMinSequenceNumber())
                        .setMaxSequenceNumber(file.getMaxSequenceNumber()).setExactRevision(file.getExactRevision())
                        .build())) {
            throw unsupported();
        }
        PaimonExactSourceFileContract.requireScan(file.getScan());
        var revision = ObjectRevisionCodec.decode(file.getExactRevision());
        if (revision.provider() != primary.provider() || !revision.scopeSha256().equals(primary.scopeSha256())
                || revision.sizeBytes() != file.getFileSize()) {
            throw unsupported();
        }
        ExactSourceReadContract.requireCanonicalUri(file.getOpaqueLocation(), revision);
        ExactSourceReadContract.publicationRoot(split).ifPresent(root -> StorageObjectScope.object(
                revision.provider().name().toLowerCase(Locale.ROOT), root, file.getOpaqueLocation()));
    }

    static int compare(PhysicalFileReference left, PhysicalFileReference right) {
        int min = Long.compare(left.getMinSequenceNumber(), right.getMinSequenceNumber());
        if (min != 0) return min;
        int max = Long.compare(left.getMaxSequenceNumber(), right.getMaxSequenceNumber());
        return max != 0 ? max : Utf8Order.compareUnsigned(left.getOpaqueLocation(), right.getOpaqueLocation());
    }

    private static IllegalArgumentException unsupported() {
        return new IllegalArgumentException("Exact Paimon primary-key merge requires the complete canonical "
                + "fixed-bucket immutable Parquet group without dependent sidecars or schema changes");
    }
}
