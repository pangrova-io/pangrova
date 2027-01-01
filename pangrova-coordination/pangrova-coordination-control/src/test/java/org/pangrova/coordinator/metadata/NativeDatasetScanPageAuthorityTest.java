package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeDatasetScanPage;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DatasetScanPartitionsResult;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Meta-native pinned manifest page contract: bounded descriptors are the only input to the
 * connector's partition cursor, and continuation never repeats or skips a partition.
 */
class NativeDatasetScanPageAuthorityTest {
    private static final byte[] MANIFEST = HexFormat.of().parseHex("11".repeat(32));
    private static final byte[] SCHEMA = HexFormat.of().parseHex("22".repeat(32));
    private static final Checksum MANIFEST_CHECKSUM = checksum(MANIFEST);
    private static final Checksum SCHEMA_CHECKSUM = checksum(SCHEMA);
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("cat").setConnectorProvider("lance").setCatalogIncarnationId("incarnation")
            .setCatalogRevision(7).setConfigurationFingerprint(MANIFEST_CHECKSUM).build();
    private static final String MEMBERSHIP = "a".repeat(64);
    private static final AcceptedSourceSnapshot SNAPSHOT = new AcceptedSourceSnapshot(
            new SourceCatalogDeployment("cat", "incarnation", 7), "tenant", "table", 1,
            "s3://warehouse/table", 3, "_pangrova/prepared/" + MEMBERSHIP + ".manifest",
            MANIFEST, SCHEMA, 256, "V2", MEMBERSHIP, 7);
    private static final AcceptedSourceSnapshotRef ACCEPTED = SourceSnapshotCodec.encode(SNAPSHOT, CATALOG);

    @Test
    void continuationAfterCursorExposesEachPartitionExactlyOnce() {
        var first = decode(page(List.of(
                partition(4, 10).setVisibleRows(8).build(),
                partition(9, 20).setVisibleRows(17).build()), 3, true, 9), OptionalLong.empty(), 2);
        assertThat(first.version()).isEqualTo(SNAPSHOT.version());
        assertThat(first.manifestSha256()).containsExactly(MANIFEST);
        assertThat(first.schemaFingerprint()).containsExactly(SCHEMA);
        assertThat(first.serializedCatalogBinding()).containsExactly(CATALOG.toByteArray());
        assertThat(first.totalPartitions()).isEqualTo(3);
        assertThat(first.partitions()).containsExactly(
                new NativeDatasetScanPage.Partition(4, 10, OptionalLong.of(8)),
                new NativeDatasetScanPage.Partition(9, 20, OptionalLong.of(17)));
        assertThat(first.nextAfter()).hasValue(9);

        var second = decode(page(List.of(partition(12, 0).setVisibleRows(0).build()), 3, false, 0),
                assertEqualsCursor(first), 2);
        assertThat(second.partitions()).containsExactly(
                new NativeDatasetScanPage.Partition(12, 0, OptionalLong.of(0)));
        assertThat(second.nextAfter()).isEmpty();

        var seen = new ArrayList<Long>();
        first.partitions().forEach(partition -> seen.add(partition.id()));
        second.partitions().forEach(partition -> seen.add(partition.id()));
        assertThat(seen).containsExactly(4L, 9L, 12L);
        assertThat(seen).doesNotHaveDuplicates().hasSize((int) first.totalPartitions());
    }

    @Test
    void emptyFinalPageIsExplicitAndCarriesNoInventedCursor() {
        var empty = decode(page(List.of(), 0, false, 0), OptionalLong.of(9), 2);
        assertThat(empty.partitions()).isEmpty();
        assertThat(empty.totalPartitions()).isZero();
        assertThat(empty.nextAfter()).isEmpty();
        assertThatThrownBy(() -> decode(page(List.of(), 1, true, 0), OptionalLong.of(9), 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Scan continuation");
    }

    @Test
    void pageCannotExceedItsBoundOrRepeatTheConsumedCursor() {
        var three = page(List.of(partition(1, 1).build(), partition(2, 1).build(), partition(3, 1).build()),
                3, false, 0);
        assertThatThrownBy(() -> decode(three, OptionalLong.empty(), 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("pinned request");
        for (var partitions : List.of(
                List.of(partition(9, 1).build()),
                List.of(partition(4, 1).build(), partition(4, 1).build()),
                List.of(partition(9, 1).build(), partition(4, 1).build()))) {
            assertThatThrownBy(() -> decode(page(partitions, partitions.size(), false, 0),
                    OptionalLong.of(9), 4))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("duplicated or inconsistent");
        }
        assertThatThrownBy(() -> decode(page(List.of(partition(4, 1).build()), 1, true, 5),
                OptionalLong.empty(), 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Scan continuation");
    }

    @Test
    void pinnedManifestSchemaVersionAndAcceptedMembershipCannotDrift() {
        var validPartition = partition(4, 10).build();
        for (var result : List.of(
                page(List.of(validPartition), 1, false, 0).toBuilder()
                        .setVersion(SNAPSHOT.version() + 1).build(),
                page(List.of(validPartition), 1, false, 0).toBuilder()
                        .setManifestSha256(checksum(HexFormat.of().parseHex("33".repeat(32)))).build(),
                page(List.of(validPartition), 1, false, 0).toBuilder()
                        .setPhysicalSchemaSha256(checksum(HexFormat.of().parseHex("44".repeat(32)))).build(),
                page(List.of(validPartition), 1, false, 0).toBuilder()
                        .clearAcceptedSnapshot().build(),
                page(List.of(validPartition), 1, false, 0).toBuilder()
                        .setAcceptedSnapshot(ACCEPTED.toBuilder().setVersion(SNAPSHOT.version() + 1)).build(),
                page(List.of(validPartition), 1, false, 0).toBuilder()
                        .setTotalPartitions(-1).build())) {
            assertThatThrownBy(() -> decode(result, OptionalLong.empty(), 2))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void everyPartitionMustRetainItsExactOwnManifestSchemaAndVisibility() {
        for (var partition : List.of(
                partition(4, 10).setAcceptedSnapshot(ACCEPTED.toBuilder()
                        .setSizeBytes(257)).build(),
                partition(4, 10).setManifestSha256(checksum(HexFormat.of().parseHex("55".repeat(32)))).build(),
                partition(4, 10).setPhysicalSchemaSha256(checksum(HexFormat.of().parseHex("66".repeat(32)))).build(),
                partition(4, -1).build(),
                partition(4, 2).setVisibleRows(3).build())) {
            assertThatThrownBy(() -> decode(page(List.of(partition), 1, false, 0),
                    OptionalLong.empty(), 2))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var mixed = page(List.of(partition(4, 10).setVisibleRows(9).build(), partition(9, 10).build()),
                2, false, 0);
        assertThatThrownBy(() -> decode(mixed, OptionalLong.empty(), 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicated or inconsistent");
    }

    @Test
    void malformedChecksumsForeignPayloadsAndOversizedRostersAreRejected() {
        var validPartition = partition(4, 10).build();
        for (var checksum : List.of(
                Checksum.newBuilder().setDigest(ByteString.copyFrom(MANIFEST)).build(),
                Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[31])).build())) {
            assertThatThrownBy(() -> decode(page(List.of(validPartition), 1, false,
                    0).toBuilder().setManifestSha256(checksum).build(), OptionalLong.empty(), 2))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("SHA-256");
        }
        assertThatThrownBy(() -> decode(response(Any.pack(Checksum.getDefaultInstance())),
                OptionalLong.empty(), 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("malformed");
        assertThatThrownBy(() -> decode(RuntimeCommandResponse.newBuilder().setSuccess(true).build(),
                OptionalLong.empty(), 2))
                .isInstanceOf(IllegalArgumentException.class);
        var many = new ArrayList<ScanPartitionDetail>();
        for (long id = 0; id < 257; id++) many.add(partition(id, 1).build());
        assertThatThrownBy(() -> decode(page(many, many.size(), false, 0), OptionalLong.empty(), 300))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("immutable scan page");
    }

    private static OptionalLong assertEqualsCursor(NativeDatasetScanPage previous) {
        return OptionalLong.of(previous.nextAfter().orElseThrow());
    }

    private static ScanPartitionDetail.Builder partition(long id, long rows) {
        return ScanPartitionDetail.newBuilder().setPartitionId(id).setPhysicalRows(rows)
                .setManifestSha256(MANIFEST_CHECKSUM).setPhysicalSchemaSha256(SCHEMA_CHECKSUM)
                .setAcceptedSnapshot(ACCEPTED);
    }

    private static DatasetScanPartitionsResult page(List<ScanPartitionDetail> partitions, long total,
            boolean hasMore, long next) {
        return DatasetScanPartitionsResult.newBuilder().setVersion(SNAPSHOT.version())
                .setAcceptedSnapshot(ACCEPTED).setManifestSha256(MANIFEST_CHECKSUM)
                .setPhysicalSchemaSha256(SCHEMA_CHECKSUM).setTotalPartitions(total)
                .addAllPartitions(partitions).setHasMore(hasMore).setNextPartitionId(next).build();
    }

    private static RuntimeCommandResponse response(Any payload) {
        return RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(payload).build();
    }

    private static NativeDatasetScanPage decode(DatasetScanPartitionsResult result, OptionalLong after,
            int pageSize) {
        return NativeDatasetScanPages.decode(response(Any.pack(result)), CATALOG, SNAPSHOT, after, pageSize);
    }

    private static NativeDatasetScanPage decode(RuntimeCommandResponse response, OptionalLong after,
            int pageSize) {
        return NativeDatasetScanPages.decode(response, CATALOG, SNAPSHOT, after, pageSize);
    }

    private static Checksum checksum(byte[] digest) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(digest)).build();
    }
}
