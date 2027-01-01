package org.pangrova.coordinator.feature;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ObjectRequirement;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Requirements;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Selected Lance delivery receipts must retain the exact manifest, ordered subset and membership digests. */
class NativeDatasetReadReceiptAuthorityTest {
    private static final String ROOT = "s3://bucket/warehouse/table";
    private static final String MANIFEST_PATH = "_pangrova/prepared/" + "a".repeat(64) + ".manifest";
    private static final String MANIFEST_CONTENT = "manifest-bytes";
    private static final byte[] MANIFEST_SHA = Sha256Digests.sha256()
            .digest(MANIFEST_CONTENT.getBytes(StandardCharsets.UTF_8));
    private static final byte[] SCHEMA = HexFormat.of().parseHex("22".repeat(32));
    private static final String MEMBERSHIP = "a".repeat(64);
    private static final ObjectLocation ROUTE = ObjectLocation.forRoot(AcceptedSourceSnapshot.REVISION_PROFILE,
            StorageType.S3, ROOT, "", "us-east-1", Map.of(), Map.of());
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setCatalogIncarnationId("instance").setCatalogRevision(1)
            .setConnectorProvider("lance").setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]))
            .build();
    private static final AcceptedSourceSnapshot SNAPSHOT = new AcceptedSourceSnapshot(
            new SourceCatalogDeployment("lake", "instance", 1), "tenant", "table", 1, ROOT, 3,
            MANIFEST_PATH, MANIFEST_SHA, SCHEMA, MANIFEST_CONTENT.length(), "V2", MEMBERSHIP, 1,
            ROUTE.revisionScopeSha256());
    private static final String SCOPE = ROUTE.revisionScopeSha256();
    private static final CatalogObjectMembership.Scope MEMBERSHIP_SCOPE =
            new CatalogObjectMembership.Scope(SCOPE, ROOT);
    private static final ExactReceipt MANIFEST = new ExactReceipt(ROOT + "/" + MANIFEST_PATH,
            ROUTE.exactRevision(MANIFEST_PATH, "manifest-v1", MANIFEST_CONTENT.length()),
            HexFormat.of().formatHex(MANIFEST_SHA));
    private static final ExactReceipt FIRST = receipt("data/a.lance", "object-v1", "first");
    private static final ExactReceipt SECOND = receipt("data/b.lance", "object-v2", "second");
    private static final List<ExactReceipt> SELECTED = List.of(FIRST, SECOND);
    private static final String SELECTED_DIGEST = selectedDigest(SELECTED);
    private static final String COMPLETE_DIGEST = "ff".repeat(32);

    @Test
    void selectedReadReceiptsRetainOnlyTheExactOrderedSubsetAndMembershipDigests() {
        var partition = partition(wire(PROJECTION, MANIFEST, SELECTED, SELECTED_DIGEST, 2, SELECTED_DIGEST));
        var selected = NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition);
        assertThat(selected.manifest()).isEqualTo(MANIFEST);
        assertThat(selected.objects()).containsExactly(FIRST, SECOND);
        assertThat(selected.selectedMembershipSha256()).isEqualTo(SELECTED_DIGEST);
        assertThat(selected.completeDataObjects()).isEqualTo(2);
        assertThat(selected.completeMembershipSha256()).isEqualTo(SELECTED_DIGEST);

        var subset = partition(wire(PROJECTION, MANIFEST, SELECTED, SELECTED_DIGEST, 3, COMPLETE_DIGEST));
        var subsetSelected = NativeDatasetReadReceiptCodec.decodeOriginalSelection(subset);
        assertThat(subsetSelected.selectedMembershipSha256()).isEqualTo(SELECTED_DIGEST);
        assertThat(subsetSelected.completeDataObjects()).isEqualTo(3);
        assertThat(subsetSelected.completeMembershipSha256()).isEqualTo(COMPLETE_DIGEST);

        var identity = SourceRetentionIdentity.from(SNAPSHOT);
        var requirements = new Requirements(identity, 4, 16,
                List.of(new ObjectRequirement("data/a.lance", 5), new ObjectRequirement("data/b.lance", 6)));
        assertThat(NativeDatasetReadReceiptCodec.decode(partition, requirements).objects())
                .containsExactly(FIRST, SECOND);
    }

    @Test
    void changedSelectedMembershipCountOrOrderCannotProduceADelivery() {
        for (var wire : List.of(
                wire(PROJECTION, MANIFEST, SELECTED, "ee".repeat(32), 2, SELECTED_DIGEST),
                wire(PROJECTION, MANIFEST, SELECTED, SELECTED_DIGEST, 2, COMPLETE_DIGEST),
                wire(PROJECTION, MANIFEST, SELECTED, SELECTED_DIGEST, 1, SELECTED_DIGEST),
                wire(PROJECTION, MANIFEST, List.of(SECOND, FIRST), SELECTED_DIGEST, 2, SELECTED_DIGEST),
                wire(List.of("key", "key"), MANIFEST, SELECTED, SELECTED_DIGEST, 2, SELECTED_DIGEST))) {
            assertThatThrownBy(() -> NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition(wire)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var identity = SourceRetentionIdentity.from(SNAPSHOT);
        var wrongPartition = new Requirements(identity, 5, 16, List.of(
                new ObjectRequirement("data/a.lance", 5), new ObjectRequirement("data/b.lance", 6)));
        assertThatThrownBy(() -> NativeDatasetReadReceiptCodec.decode(partition(wire(PROJECTION, MANIFEST,
                SELECTED, SELECTED_DIGEST, 2, SELECTED_DIGEST)), wrongPartition))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("another accepted partition");
        var missingObject = new Requirements(identity, 4, 16, List.of(
                new ObjectRequirement("data/a.lance", 5)));
        assertThatThrownBy(() -> NativeDatasetReadReceiptCodec.decode(partition(wire(PROJECTION, MANIFEST,
                SELECTED, SELECTED_DIGEST, 2, SELECTED_DIGEST)), missingObject))
                .isInstanceOf(IllegalArgumentException.class);
        var unselected = new Requirements(identity, 4, 16, List.of(
                new ObjectRequirement("data/a.lance", 5), new ObjectRequirement("data/b.lance", 6),
                new ObjectRequirement("data/c.lance", 7)));
        assertThatThrownBy(() -> NativeDatasetReadReceiptCodec.decode(partition(wire(PROJECTION, MANIFEST,
                SELECTED, SELECTED_DIGEST, 2, SELECTED_DIGEST)), unselected))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void tamperedManifestObjectPathOrPartitionIdentityIsRejectedBeforeDelivery() {
        var changedManifest = new ExactReceipt(ROOT + "/_pangrova/prepared/other.manifest",
                MANIFEST.revision(), MANIFEST.sha256());
        assertThatThrownBy(() -> NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition(wire(
                PROJECTION, changedManifest, SELECTED, SELECTED_DIGEST, 2, SELECTED_DIGEST))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("original route or key");
        var wrongManifestContent = new ExactReceipt(MANIFEST.uri(), MANIFEST.revision(), "33".repeat(32));
        assertThatThrownBy(() -> NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition(wire(
                PROJECTION, wrongManifestContent, SELECTED, SELECTED_DIGEST, 2, SELECTED_DIGEST))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Read manifest");
        var escaped = wire(PROJECTION, MANIFEST, SELECTED, SELECTED_DIGEST, 2, SELECTED_DIGEST).toBuilder()
                .clearObjects().addObjects(LanceReadObjectReceipt.newBuilder()
                        .setRelativePath("../escape.lance")
                        .setRevision(ObjectRevisionCodec.encode(FIRST.revision()))
                        .setContentSha256(checksum(FIRST.sha256()))).build();
        assertThatThrownBy(() -> NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition(escaped)))
                .isInstanceOf(IllegalArgumentException.class);
        var manifestAsData = new ExactReceipt(MANIFEST.uri(), MANIFEST.revision(), MANIFEST.sha256());
        assertThatThrownBy(() -> NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition(wire(
                PROJECTION, MANIFEST, List.of(manifestAsData), selectedDigest(List.of(manifestAsData)), 1,
                selectedDigest(List.of(manifestAsData))))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeDatasetReadReceiptCodec.decodeOriginalSelection(ScanPartitionDetail
                .newBuilder(partition(wire(PROJECTION, MANIFEST, SELECTED, SELECTED_DIGEST, 2, SELECTED_DIGEST)))
                .setManifestSha256(checksum(HexFormat.of().parseHex("44".repeat(32)))).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("another accepted partition");
        assertThatThrownBy(() -> NativeDatasetReadReceiptCodec.decodeOriginalSelection(ScanPartitionDetail
                .newBuilder(partition(wire(PROJECTION, MANIFEST, SELECTED, SELECTED_DIGEST, 2, SELECTED_DIGEST)))
                .clearAcceptedSnapshot().build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("lacks original exact read receipts");
        assertThatThrownBy(() -> NativeDatasetReadReceiptCodec.decodeOriginalSelection(ScanPartitionDetail
                .newBuilder(partition(wire(PROJECTION, MANIFEST, SELECTED, SELECTED_DIGEST, 2, SELECTED_DIGEST)))
                .clearExactReadReceipts().build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("lacks original exact read receipts");
    }

    private static final List<String> PROJECTION = List.of("key", "$pangrova$row_position");

    private static ExactReceipt receipt(String relative, String version, String content) {
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        return new ExactReceipt(ROOT + "/" + relative, ROUTE.exactRevision(relative, version, bytes.length),
                Sha256Digests.sha256Hex(bytes));
    }

    private static String selectedDigest(List<ExactReceipt> receipts) {
        var required = new java.util.ArrayList<Required>();
        for (var receipt : receipts) {
            required.add(new Required(receipt.uri(), receipt.revision().sizeBytes()));
        }
        return CatalogObjectMembership.verifyExact(MEMBERSHIP_SCOPE, required.iterator(), receipts.iterator())
                .digest(MEMBERSHIP_SCOPE);
    }

    private static LanceReadObjectReceipt encode(ExactReceipt receipt) {
        return LanceReadObjectReceipt.newBuilder()
                .setRelativePath(receipt.uri().substring(ROOT.length() + 1))
                .setRevision(ObjectRevisionCodec.encode(receipt.revision()))
                .setContentSha256(checksum(receipt.sha256())).build();
    }

    private static LancePartitionReadReceipts wire(List<String> projection, ExactReceipt manifest,
            List<ExactReceipt> objects, String selectedDigest, long completeDataObjects, String completeDigest) {
        var builder = LancePartitionReadReceipts.newBuilder().setManifest(encode(manifest))
                .setSelectedMembershipSha256(checksum(selectedDigest))
                .setCompleteDataObjects(completeDataObjects)
                .setCompleteMembershipSha256(checksum(completeDigest))
                .addAllPhysicalProjection(projection);
        objects.forEach(object -> builder.addObjects(encode(object)));
        return builder.build();
    }

    private static ScanPartitionDetail partition(LancePartitionReadReceipts receipts) {
        var reference = SourceSnapshotCodec.encode(SNAPSHOT, CATALOG);
        return ScanPartitionDetail.newBuilder().setPartitionId(4).setPhysicalRows(16)
                .setManifestSha256(reference.getManifestSha256())
                .setPhysicalSchemaSha256(reference.getPhysicalSchemaSha256())
                .setAcceptedSnapshot(reference).setExactReadReceipts(receipts).build();
    }

    private static Checksum checksum(String sha256) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(HexFormat.of().parseHex(sha256))).build();
    }

    private static Checksum checksum(byte[] digest) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(digest)).build();
    }
}
