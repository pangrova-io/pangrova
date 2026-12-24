package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceBlobDescriptor;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LanceBlobPlacement;
import org.pangrova.protocol.v2.LanceBlobPlanResult;
import org.pangrova.protocol.v2.LanceBlobSelection;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;
import org.pangrova.protocol.v2.RetainedBlobReadDetail;

import java.util.HexFormat;
import java.util.List;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Ordinary typed direct-plan and payload proof consistency; no provider/Worker qualification. */
class RetainedExtentBlobReadContractTest {
    private static final HexFormat HEX = HexFormat.of();
    private static final String PATH = "data/descriptor.lance";

    @Test
    void exactTypedDirectPlanBindsSameRootAndPayloadProofOnBothOriginalProviders() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var read = typed(provider);
            assertThat(RetainedBlobReadContract.requireSelection(read).version()).isEqualTo(2L);
            assertThat(RetainedBlobReadContract.requireDirectPlan(RetainedBlobReadContract.plan(read))).isEqualTo(read);
            var eof = read.toBuilder().setRangeOffset(8).setRangeLength(0).build();
            assertThat(RetainedBlobReadContract.requireSelection(eof).version()).isEqualTo(2L);
            var interior = read.toBuilder().setRangeLength(0).clearPayload().clearPayloadMemberProof().build();
            assertThat(RetainedBlobReadContract.requireSelection(interior).version()).isEqualTo(2L);
            var nil = interior.toBuilder().setRangeOffset(0).setOriginalPlan(
                    interior.getOriginalPlan().toBuilder().setIsNull(true).clearBlobDescriptor()).build();
            assertThat(RetainedBlobReadContract.requireSelection(nil).version()).isEqualTo(2L);
            for (var invalid : List.of(read.toBuilder().clearPayloadMemberProof().build(),
                    read.toBuilder().clearExtentRoleSha256().build(),
                    read.toBuilder().setExtentRoleSha256(digest("substituted release")).build(),
                    read.toBuilder().clearPayload().build(), interior.toBuilder()
                            .setPayloadMemberProof(read.getPayloadMemberProof()).build(),
                    nil.toBuilder().setPayloadMemberProof(read.getPayloadMemberProof()).build(),
                    read.toBuilder().setPayloadMemberProof(read.getPayloadMemberProof().toBuilder()
                            .setCreatedIntentSha256(digest("different creator"))).build(),
                    read.toBuilder().setPayload(read.getPayload().toBuilder()
                            .setRevision(read.getPayload().getRevision().toBuilder()
                                    .setVersionId("different"))).build(),
                    read.toBuilder().setSelection(read.getSelection().toBuilder().setCompleteDataObjects(1)).build())) {
                assertThatThrownBy(() -> RetainedBlobReadContract.requireSelection(invalid))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    private static RetainedBlobReadDetail typed(StorageType provider) {
        String uri = provider.name().toLowerCase(Locale.ROOT) + "://bucket/db/t";
        String route = Sha256Digests.sha256Hex("exact " + provider);
        var intent = digest("successor");
        String manifestPath = "_pangrova/prepared/" + HEX.formatHex(intent.toByteArray()) + ".manifest";
        var manifest = receipt(provider, uri, route, manifestPath, 10, digest("manifest"));
        var snapshot = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 1, uri, 2, manifestPath, digest("manifest").toByteArray(),
                digest("schema").toByteArray(), 10, "V2", HEX.formatHex(intent.toByteArray()), 3, route);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(3)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{3})).build();
        var payload = receipt(provider, uri, route, PATH, 100, digest("bytes"));
        var wire = NativeDatasetReadReceiptCodec.encodeObject(uri, payload);
        var proof = LanceBlobMemberProof.newBuilder().setRelativePath(PATH).setRole(3).setCreatedVersion(1)
                .setCreatedIntentSha256(digest("original"))
                .setSparseProof(ByteString.copyFrom(new byte[]{0, 0})).build();
        var stable = LanceBlobExtentProfile.sourceScope(snapshot);
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(2).setRows(3)
                .setSourceScopeSha256(ByteString.copyFrom(stable)).setPublicationIntentSha256(intent)
                .setDataObjects(1).setDataBytes(100).setBlobFieldId(0).setRowRootSha256(digest("row"))
                .setMemberRootSha256(ByteString.copyFrom(LanceBlobMemberProofVerifier.commitment(stable, 2,
                        intent.toByteArray(), 1, 100, proof, 100, wire)))
                .setPackIndexSha256(digest("index")).setPackIndexBytes(12).setPackBytes(100)
                .setPackSha256(digest("pack")).build();
        String packPath = "_pangrova/blob-extents/" + snapshot.membershipId()
                + "/" + HEX.formatHex(root.getPackSha256().toByteArray()) + ".bin";
        var pack = receipt(provider, uri, route, packPath, 100, digest("pack"));
        var scope = new CatalogObjectMembership.Scope(route, uri);
        var selected = CatalogObjectMembership.verifyExact(scope,
                List.of(new Required(payload.uri(), 100)).iterator(), List.of(payload).iterator());
        var selection = LanceBlobSelection.newBuilder().setAcceptedSnapshot(
                        SourceSnapshotCodec.encodeExtent(snapshot, catalog))
                .setClosureProfile(LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK)
                .setExtentRoleSha256(digest("independent release"))
                .setExtentRoot(root).setExtentPack(NativeDatasetReadReceiptCodec.encodeObject(uri, pack))
                .setManifest(NativeDatasetReadReceiptCodec.encodeObject(uri, manifest))
                .setSemanticSchemaSha256(ProtocolChecksums.sha256(new byte[]{7}))
                .setPartitionId(0).setPhysicalOffset(0).setStableRowId(0).setFieldId(0).setFieldName("image")
                .addDescriptorObjects(wire).addMemberProofs(proof)
                .setSelectedMembershipSha256(NativeDatasetReadReceiptCodec.checksum(selected.digest(scope)))
                .setMetadataBudgetBytes(4096).setDecodedByteBudget(4096).setObjectReadBudgetBytes(4096).build();
        var plan = LanceBlobPlanResult.newBuilder().setSdkJoined(true).setFieldName("image")
                .setSelectionSha256(ProtocolChecksums.sha256(selection.toByteArray()))
                .setBlobDescriptor(LanceBlobDescriptor.newBuilder()
                        .setPlacement(LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE)
                        .setRelativePath(PATH).setObjectOffset(2).setLength(8).setExpectedObjectBytes(100)).build();
        return RetainedBlobReadDetail.newBuilder().setPlanNodeId("extent_blob")
                .setExtentRoleSha256(digest("independent release"))
                .setDatasetManifestSha256(digest("dataset")).setOutputSchema(RetainedBlobReadContract.outputSchema())
                .setSelection(selection).setOriginalPlan(plan).setPayload(wire).setPayloadMemberProof(proof)
                .setRangeOffset(1).setRangeLength(7).build();
    }

    private static ExactReceipt receipt(StorageType provider, String uri, String scope, String path,
            long size, ByteString digest) {
        return new ExactReceipt(uri + "/" + path, new ExactObjectRevision(provider, scope, "db/t/" + path,
                "version", size), HEX.formatHex(digest.toByteArray()));
    }

    private static ByteString digest(String value) {
        return ByteString.fromHex(Sha256Digests.sha256Hex(value));
    }
}
