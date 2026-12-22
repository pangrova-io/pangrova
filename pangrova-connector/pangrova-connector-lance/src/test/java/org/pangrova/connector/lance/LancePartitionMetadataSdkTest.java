package org.pangrova.connector.lance;

import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.source.SourceSnapshotCodec;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

/** Real local Java SDK descriptor oracle, not admission or provider read receipts. */
class LancePartitionMetadataSdkTest {
    @TempDir Path warehouse;

    @Test
    void historicalSdkPartitionsDescribeTheDatasetAndNotAnObjectByteRange() throws Exception {
        var observed = new LanceHistoricalReadTestData(warehouse).sdkPair(true).before();
        var state = observed.state();
        var table = LanceOutputHandleCodec.MAPPER.readValue(state.payload(), LanceTableHandle.class);
        var deployment = new SourceCatalogDeployment(table.catalog(), "metadata-fixture", 1);
        var catalog = LanceHistoricalReadTestData.catalogFixtureWire(deployment);
        // A local fixture carries the observed SDK manifest bytes. No catalog or
        // object-store publication authority is claimed by this test.
        String membership = "a".repeat(64);
        String manifestPath = "_pangrova/prepared/" + membership + ".manifest";
        Path manifest = Path.of(table.datasetUri()).resolve(manifestPath);
        Files.createDirectories(manifest.getParent());
        Files.write(manifest, observed.manifest());
        var snapshot = new AcceptedSourceSnapshot(deployment, table.tenantId(), table.tableId(), 1,
                table.datasetUri(), table.version(), manifestPath,
                LanceHistoricalReadTestData.digest(observed.manifest()), table.schemaFence(),
                observed.manifest().length, "V1", membership, 1);

        try (var allocator = new RootAllocator(64L * 1024 * 1024)) {
            var page = LanceHistoricalReadTestData.sdkPage(allocator, snapshot, catalog, OptionalLong.empty(), 256);
            assertThat(page.partitions()).isNotEmpty();
            assertThat(page.partitions().stream().mapToLong(partition -> partition.physicalRows()).sum())
                    .isEqualTo(table.rowCount());
            for (var partition : page.partitions()) {
                var split = new LanceDataSplit(table, partition, catalog, page.manifestSha256(), snapshot)
                        .toDataSplit();
                assertThat(split.getOpaqueLocation()).isEqualTo(table.datasetUri());
                assertThat(split.getStartOffset()).isZero();
                assertThat(split.getLength()).isZero();
                var detail = split.getFileDetail().getScanPartition();
                assertThat(detail.getPartitionId()).isEqualTo(partition.id());
                assertThat(detail.getPhysicalRows()).isEqualTo(partition.physicalRows());
                assertThat(detail.getAcceptedSnapshot()).isEqualTo(SourceSnapshotCodec.encode(snapshot,
                        split.getCatalog()));
                assertThat(detail.hasExactReadReceipts()).isFalse();
                assertThat(split.hasExactSourceRevision()).isFalse();
                assertThat(ExactSourceReadContract.publicationScope(split)).isEmpty();
                assertThat(DataSplitProtoCodec.requireStableSplitId(split)).isEqualTo(split.getSplitId());
            }
        }
    }
}
