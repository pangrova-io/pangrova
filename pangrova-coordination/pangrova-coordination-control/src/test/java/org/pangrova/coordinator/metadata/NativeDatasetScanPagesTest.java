package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import java.util.List;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DatasetScanPartitionsResult;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import static org.junit.jupiter.api.Assertions.assertEquals;

class NativeDatasetScanPagesTest {
    private static final Checksum DIGEST = Checksum.newBuilder()
            .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(ByteString.copyFrom(new byte[32])).build();
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("cat").setConnectorProvider("lance").setCatalogIncarnationId("incarnation")
            .setCatalogRevision(7).setConfigurationFingerprint(DIGEST).build();
    private static final String MEMBERSHIP = "a".repeat(64);
    private static final AcceptedSourceSnapshot SNAPSHOT = new AcceptedSourceSnapshot(
            new SourceCatalogDeployment("cat", "incarnation", 7), "tenant", "table", 1,
            "file:///warehouse/table", 3, "_pangrova/prepared/" + MEMBERSHIP + ".manifest",
            new byte[32], new byte[32], 256, "V2", MEMBERSHIP, 7);

    @Test
    void preservesVisibleAndPhysicalRowsIncludingExplicitZero() {
        var page = decode(List.of(partition(1, 4).setVisibleRows(3).build(),
                partition(2, 2).setVisibleRows(0).build()));
        assertEquals(List.of(
                new NativeDatasetScanPage.Partition(1, 4, OptionalLong.of(3)),
                new NativeDatasetScanPage.Partition(2, 2, OptionalLong.of(0))), page.partitions());
    }

    @Test
    void keepsUnprovedVisibilityAbsentAcrossThePage() {
        var page = decode(List.of(partition(1, 4).build(), partition(2, 2).build()));
        assertEquals(List.of(
                new NativeDatasetScanPage.Partition(1, 4),
                new NativeDatasetScanPage.Partition(2, 2)), page.partitions());
    }

    private static ScanPartitionDetail.Builder partition(long id, long rows) {
        return ScanPartitionDetail.newBuilder().setPartitionId(id).setPhysicalRows(rows)
                .setManifestSha256(DIGEST).setPhysicalSchemaSha256(DIGEST)
                .setAcceptedSnapshot(SourceSnapshotCodec.encode(SNAPSHOT, CATALOG));
    }

    private static NativeDatasetScanPage decode(List<ScanPartitionDetail> partitions) {
        var result = DatasetScanPartitionsResult.newBuilder().setVersion(SNAPSHOT.version())
                .setAcceptedSnapshot(SourceSnapshotCodec.encode(SNAPSHOT, CATALOG))
                .setManifestSha256(DIGEST).setPhysicalSchemaSha256(DIGEST)
                .setTotalPartitions(partitions.size()).addAllPartitions(partitions).build();
        var response = RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(Any.pack(result)).build();
        return NativeDatasetScanPages.decode(response, CATALOG, SNAPSHOT, OptionalLong.empty(), 2);
    }
}
