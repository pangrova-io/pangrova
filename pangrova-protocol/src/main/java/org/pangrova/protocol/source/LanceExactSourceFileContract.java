package org.pangrova.protocol.source;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.ScanPartitionDetail;

/**
 * Canonical private retained Lance partition cohort; no reader or retained owner is granted here.
 * Lance splits represent manifest partitions, not whole files. The exact object revision
 * addresses the dataset as a logical object; the partition ID provides sub-positioning.
 */
final class LanceExactSourceFileContract {
    private LanceExactSourceFileContract() {}

    static void requireShape(DataSplit split, ExactObjectRevision revision) {
        var detail = split.getFileDetail();
        var scan = detail.getScanPartition();
        if (!split.hasFileDetail() || !detail.hasScanPartition() || detail.hasPhysicalFileScan()
                || detail.hasIceberg() || detail.hasPaimon()
                || detail.getFileFormat() != FileFormat.FILE_FORMAT_LANCE
                || split.getStartOffset() != 0 || split.getLength() != 0
                || revision.sizeBytes() != 0
                || split.getDataObjectId().isBlank()
                || split.getOpaqueLocation().isBlank()) {
            throw unsupported();
        }
        requirePartition(scan);
    }

    private static void requirePartition(ScanPartitionDetail scan) {
        if (scan.getPartitionId() < 0 || scan.getPhysicalRows() <= 0
                || !scan.hasManifestSha256() || !scan.hasAcceptedSnapshot()
                || !scan.hasPhysicalSchemaSha256()
                || scan.getManifestSha256().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || scan.getManifestSha256().getDigest().size() != 32
                || scan.getPhysicalSchemaSha256().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || scan.getPhysicalSchemaSha256().getDigest().size() != 32
                || scan.hasExactReadReceipts()) {
            throw unsupported();
        }
    }

    private static IllegalArgumentException unsupported() {
        return new IllegalArgumentException("Exact Lance source requires its whole manifest partition "
                + "without read receipts, dependent sidecars or non-Lance file detail");
    }
}
