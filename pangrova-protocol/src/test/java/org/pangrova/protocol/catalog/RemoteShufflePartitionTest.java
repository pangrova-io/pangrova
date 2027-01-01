package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RemoteShufflePartitionTest {
    @Test
    void bindsEveryOriginalVersionAndRejectsMixedMembership() {
        var a = file("a", "a1", 3);
        var b = file("b", "b1", 3);
        var selected = TaskRequest.newBuilder().addSplits(a).addSplits(b).build();
        var proof = RemoteShuffleAdmission.nativePartition(selected, a);
        assertEquals(40, proof.size());
        assertEquals(proof, RemoteShuffleAdmission.nativePartition(selected, b));
        assertNotEquals(proof, RemoteShuffleAdmission.nativePartition(
                selected.toBuilder().setSplits(1, file("b", "b2", 3)).build(), a));
        assertThrows(IllegalArgumentException.class, () -> RemoteShuffleAdmission.nativePartition(
                selected.toBuilder().setSplits(1, file("b", "b1", 4)).build(), a));
        assertThrows(IllegalArgumentException.class, () -> RemoteShuffleAdmission.nativePartition(
                selected.toBuilder().addSplits(file("a", "a2", 3)).build(), a));
    }

    private static DataSplit file(String key, String version, long snapshot) {
        var path = "lake/records/data/" + key + ".parquet";
        var uri = "s3://bucket/" + path;
        var file = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", "lake.db.records", Long.toString(snapshot), uri, uri, 0, 200, Map.of(),
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                        .setIceberg(IcebergSplitDetail.newBuilder().setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                                .setSnapshotId(snapshot).setDataFileSizeBytes(200)).build()));
        var raw = file.toBuilder().setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogIncarnationId("instance").setCatalogRevision(1).setConnectorProvider("iceberg")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]))).build();
        var exact = new ExactObjectRevision(StorageType.S3, "a".repeat(64), path, version, 200);
        return ExactSourceReadContract.attachIceberg(raw, exact, "s3://bucket/lake/records");
    }
}
