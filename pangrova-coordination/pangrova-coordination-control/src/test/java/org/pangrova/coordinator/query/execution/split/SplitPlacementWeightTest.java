package org.pangrova.coordinator.query.execution.split;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.DeletionVectorReference;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.PhysicalFileScanDetail;
import org.pangrova.protocol.v2.PhysicalFileReference;
import org.pangrova.protocol.v2.LsmLevelDetail;
import org.pangrova.protocol.v2.PaimonSplitDetail;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import static org.assertj.core.api.Assertions.assertThat;

class SplitPlacementWeightTest {
    private static final long OPEN = 4L * 1024 * 1024;

    @Test
    void manifestPartitionsUseKnownRowsAndRetainANonzeroWeightWithoutThem() {
        var partition = FileSplitDetail.newBuilder()
                .setScanPartition(ScanPartitionDetail.newBuilder().setPhysicalRows(800));
        assertThat(SplitPlacementWeight.estimate(split(partition), 0, 0)).isEqualTo(OPEN + 800 * 32L);

        partition.setScanPartition(ScanPartitionDetail.getDefaultInstance());
        assertThat(SplitPlacementWeight.estimate(split(partition), 0, 0)).isEqualTo(OPEN);
    }

    @Test
    void physicalRowsUseTheExactRowIntervalAndChargeDeletionVectorWork() {
        var scan = PhysicalFileScanDetail.newBuilder().setPhysicalRows(1000).setRowStart(500).setRowEnd(600)
                .setDeletionVector(DeletionVectorReference.newBuilder().setByteLength(250).setCardinality(20));
        var detail = FileSplitDetail.newBuilder().setPhysicalFileScan(scan);
        assertThat(SplitPlacementWeight.estimate(split(detail), 2000, 0))
                .isEqualTo(2 * OPEN + 2000 + 100 * 32L + 250 + 20 * 32L);
    }

    @Test
    void restoredMergeAccountsForEveryBoundPhysicalFileWithoutDoubleCounting() {
        var first = PhysicalFileReference.newBuilder().setFileSize(1_000)
                .setScan(PhysicalFileScanDetail.newBuilder().setPhysicalRows(8).setRowEnd(8));
        var second = PhysicalFileReference.newBuilder().setFileSize(750)
                .setScan(PhysicalFileScanDetail.newBuilder().setPhysicalRows(4).setRowEnd(4));
        var detail = FileSplitDetail.newBuilder().setPaimon(PaimonSplitDetail.newBuilder().setNeedsMerge(true)
                .addLsmLevels(LsmLevelDetail.newBuilder().setLevel(1).addFiles(first))
                .addLsmLevels(LsmLevelDetail.newBuilder().setLevel(0).addFiles(second)));
        var restored = split(detail).toBuilder().setLength(1_000).build();
        long expected = 2 * OPEN + 1_750 + 12 * 64;
        assertThat(SplitPlacementWeight.forBoundSplit(restored)).isEqualTo(expected);
        assertThat(SplitPlacementWeight.estimate(restored, 1_750, 12)).isEqualTo(expected);
        assertThat(SplitPlacementWeight.estimate(restored, 2_000, 12)).isEqualTo(expected + 250);
    }

    @Test
    void restoredMowAccountsForTheOriginalDataAndVectorRangesOnce() {
        var scan = PhysicalFileScanDetail.newBuilder().setPhysicalRows(5).setRowEnd(5)
                .setDeletionVector(DeletionVectorReference.newBuilder().setByteLength(20).setCardinality(2));
        var detail = FileSplitDetail.newBuilder().setPhysicalFileScan(scan)
                .setPaimon(PaimonSplitDetail.newBuilder().setDeletionVectorsEnabled(true)
                        .setReadMode(PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY));
        var restored = split(detail).toBuilder().setConnectorId("paimon").setLength(200).build();
        long expected = 2 * OPEN + 200 + 20 + 16 + 7 * 32L;
        assertThat(SplitPlacementWeight.forBoundSplit(restored)).isEqualTo(expected);
        assertThat(SplitPlacementWeight.estimate(restored, 236, 5)).isEqualTo(expected);
    }

    @Test
    void estimatesSaturateWithoutWrappingIntoAnIdlePartition() {
        var detail = FileSplitDetail.newBuilder()
                .setScanPartition(ScanPartitionDetail.newBuilder().setPhysicalRows(Long.MAX_VALUE));
        assertThat(SplitPlacementWeight.estimate(split(detail), Long.MAX_VALUE, 0))
                .isEqualTo(Long.MAX_VALUE);
    }

    private static DataSplit split(FileSplitDetail.Builder detail) {
        return DataSplit.newBuilder().setFileDetail(detail).build();
    }
}
