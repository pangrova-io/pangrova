package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceBlobAppendBase;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobCandidateSelection;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LanceBlobSelection;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput;
import org.pangrova.protocol.v2.OriginalArrowRetainedFileInput;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.util.HexFormat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceBlobExtentProfileTest {
    private static final String INTENT = Sha256Digests.sha256Hex("intent");
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setConnectorProvider("lance").setCatalogIncarnationId("incarnation")
            .setCatalogRevision(3).setConfigurationFingerprint(Checksum.newBuilder()
                    .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(digest("configuration")))
            .build();

    @Test
    void stableSourceAndExtentRootAreDistinctFromThePhysicalProviderIdentity() {
        var snapshot = snapshot(2, INTENT);
        byte[] scope = LanceBlobExtentProfile.sourceScope(snapshot);
        assertThat(HexFormat.of().formatHex(scope))
                .isEqualTo("3826240f978a0b1ae0eb426101f1940c0d44c7e141a1b0629d554980eb042910");
        assertThat(LanceBlobExtentProfile.sourceScope(snapshot(3, Sha256Digests.sha256Hex("later"))))
                .isEqualTo(scope);
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(2).setRows(4097)
                .setSourceScopeSha256(ByteString.copyFrom(scope))
                .setPublicationIntentSha256(ByteString.fromHex(INTENT)).setDataObjects(2).setDataBytes(100)
                .setBlobFieldId(0).setRowRootSha256(digest("row root")).setMemberRootSha256(digest("member root"))
                .setPackIndexSha256(digest("index")).setPackIndexBytes(530).setPackBytes(4096)
                .setPackSha256(digest("pack")).build();
        // Structural evidence only: ordinary route below still refuses profile2.
        LanceBlobExtentProfile.requireRoot(root, snapshot);
        for (var changed : new LanceBlobExtentRoot[]{
                root.toBuilder().setSourceScopeSha256(digest("other scope")).build(),
                root.toBuilder().setPublicationIntentSha256(digest("other intent")).build(),
                root.toBuilder().setVersion(3).build(), root.toBuilder().setFormatVersion(2).build(),
                root.toBuilder().setDataBytes(-1).build(), root.toBuilder().setPackBytes(1024 * 1024 + 1).build(),
                root.toBuilder().setPackIndexBytes(root.getPackBytes()).build(),
                root.toBuilder().clearBlobFieldId().build(),
                root.toBuilder().setParentPackSha256(ByteString.copyFromUtf8("bad")).build()}) {
            assertThatThrownBy(() -> LanceBlobExtentProfile.requireRoot(changed, snapshot))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void originalFlatReadersRejectExplicitAndMixedProfilesBeforeLegacyEvidence() {
        var snapshot = snapshot(2, INTENT);
        var legacy = SourceSnapshotCodec.encode(snapshot, CATALOG);
        assertThat(legacy.getClosureProfileValue()).isZero();
        assertThat(SourceSnapshotCodec.encode(SourceSnapshotCodec.decode(legacy, CATALOG), CATALOG))
                .isEqualTo(legacy);
        assertThat(SourceSnapshotCodec.encode(snapshot, CATALOG).toByteArray()).isEqualTo(legacy.toByteArray());
        for (int profile : new int[]{2, 99}) {
            assertLegacyFailure(() -> SourceSnapshotCodec.decode(
                    legacy.toBuilder().setClosureProfileValue(profile).build(), CATALOG));
            assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyReceipts(
                    LancePartitionReadReceipts.newBuilder().setClosureProfileValue(profile).build()));
        }
        var root = LanceBlobExtentRoot.getDefaultInstance();
        var pack = LanceReadObjectReceipt.getDefaultInstance();
        assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyReceipts(
                LancePartitionReadReceipts.newBuilder().setExtentRoot(root).build()));
        assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyReceipts(
                LancePartitionReadReceipts.newBuilder().setExtentPack(pack).build()));
        assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyReceipts(
                LancePartitionReadReceipts.newBuilder().addMemberProofs(LanceBlobMemberProof.getDefaultInstance())
                        .build()));
        assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyBlobSelection(
                LanceBlobSelection.newBuilder().setAcceptedSnapshot(legacy).setExtentPack(pack).build()));
        assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyStage(
                LanceBlobStageControlRequest.newBuilder().setInput(
                        LanceBlobStageInputRequest.newBuilder().setClosureProfileValue(2)).build()));
        assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyAppend(
                LanceBlobAppendBase.newBuilder().setExtentRoot(root).build()));
        assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyCandidate(
                LanceBlobCandidateSelection.newBuilder().setExtentPack(pack).build()));
        assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyInventory(
                LanceBlobStageInventory.newBuilder().addMembers(
                        LanceBlobStageInventory.Member.newBuilder().setRole(
                                LanceBlobStageInventory.Member.Role.EXTENT_PACK)).build()));
        assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyObservation(
                LanceBlobCandidateObserveResult.newBuilder().addFieldRows(
                        LanceBlobCandidateObserveResult.FieldRows.newBuilder().setExtentRoot(root)).build()));
        var media = OriginalArrowRetainedMediaInput.newBuilder()
                .setSelection(LanceBlobSelection.newBuilder().setAcceptedSnapshot(legacy)).build();
        var oldNestedMedia = OriginalArrowInputAllocation.newBuilder().setRetainedMedia(media).build();
        LanceBlobExtentProfile.requireLegacyStage(LanceBlobStageControlRequest.newBuilder()
                .setInput(LanceBlobStageInputRequest.newBuilder().setAllocation(oldNestedMedia)).build());
        LanceBlobExtentProfile.requireLegacyCandidate(LanceBlobCandidateSelection.newBuilder()
                .setRetainedMedia(media).build());
        var newerMedia = media.toBuilder().setSelection(media.getSelection().toBuilder()
                .setClosureProfileValue(2)).build();
        assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyStage(LanceBlobStageControlRequest.newBuilder()
                .setInput(LanceBlobStageInputRequest.newBuilder().setAllocation(
                        OriginalArrowInputAllocation.newBuilder().setRetainedMedia(newerMedia))).build()));
        assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyCandidate(LanceBlobCandidateSelection
                .newBuilder().setRetainedMedia(newerMedia).build()));
        var newerFile = OriginalArrowRetainedFileInput.newBuilder()
                .setSourceSnapshot(legacy.toBuilder().setClosureProfileValue(99)).build();
        assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyStage(LanceBlobStageControlRequest.newBuilder()
                .setInput(LanceBlobStageInputRequest.newBuilder().setAllocation(
                        OriginalArrowInputAllocation.newBuilder().setRetainedFile(newerFile))).build()));
        assertLegacyFailure(() -> LanceBlobExtentProfile.requireLegacyCandidate(LanceBlobCandidateSelection
                .newBuilder().setRetainedFile(newerFile).build()));
        LanceBlobExtentProfile.requireLegacyReceipts(LancePartitionReadReceipts.getDefaultInstance());
        LanceBlobExtentProfile.requireLegacySnapshot(AcceptedSourceSnapshotRef.getDefaultInstance());
    }

    @Test
    void privateOssExtentAppendRouteRequiresOriginalCanonicalTypedBase() {
        var base = snapshot(2, INTENT);
        var oss = new AcceptedSourceSnapshot(base.deployment(), base.tenant(), base.tableId(),
                base.generation(), "oss://bucket/db/t", base.version(), base.manifestRelativePath(),
                base.manifestSha256(), base.schemaSha256(), base.manifestSize(), base.namingScheme(),
                base.membershipId(), base.acceptedOriginRevision(), base.exactRevisionScopeSha256());
        var binding = LanceWriteBinding.newBuilder().setDatasetUri(oss.datasetUri()).setCatalog(CATALOG)
                .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                .setExpectedReadVersion(oss.version()).setBaseSnapshot(SourceSnapshotCodec.encodeExtent(oss, CATALOG))
                .setSchemaFenceSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(oss.schemaSha256())))
                .setOriginalInputAllocation(OriginalArrowInputAllocation.newBuilder().setMaximumRows(4096))
                .build();
        java.util.function.Function<LanceWriteBinding, byte[]> wire =
                value -> WriteOutputBinding.newBuilder().setLance(value).build().toByteArray();
        assertThat(LanceBlobExtentProfile.isOriginalOssExtentAppend(wire.apply(binding))).isTrue();
        assertThat(LanceBlobExtentProfile.isOriginalOssExtentAppend(wire.apply(binding.toBuilder()
                .setDatasetUri("s3://bucket/db/t").build()))).isFalse();
        assertThat(LanceBlobExtentProfile.isOriginalOssExtentAppend(wire.apply(binding.toBuilder()
                .setBaseSnapshot(SourceSnapshotCodec.encode(oss, CATALOG)).build()))).isFalse();
        assertThat(LanceBlobExtentProfile.isOriginalOssExtentAppend(WriteOutputBinding.getDefaultInstance()
                .toByteArray())).isFalse();
        assertThatThrownBy(() -> LanceBlobExtentProfile.isOriginalOssExtentAppend(new byte[]{(byte) 0x80}))
                .isInstanceOf(IllegalArgumentException.class);
        for (var invalid : new LanceWriteBinding[]{
                binding.toBuilder().clearOriginalInputAllocation().build(),
                binding.toBuilder().setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE).build(),
                binding.toBuilder().setExpectedReadVersion(3).build(),
                binding.toBuilder().setCatalog(CATALOG.toBuilder().setCatalogRevision(4)).build(),
                binding.toBuilder().setSchemaFenceSha256(binding.getSchemaFenceSha256().toBuilder()
                        .setDigest(digest("wrong schema"))).build(),
                binding.toBuilder().setOriginalInputAllocation(binding.getOriginalInputAllocation().toBuilder()
                        .setRetainedFile(OriginalArrowRetainedFileInput.getDefaultInstance())).build(),
                binding.toBuilder().setOriginalInputAllocation(binding.getOriginalInputAllocation().toBuilder()
                        .setRetainedMedia(OriginalArrowRetainedMediaInput.getDefaultInstance())).build()}) {
            assertThatThrownBy(() -> LanceBlobExtentProfile.isOriginalOssExtentAppend(wire.apply(invalid)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static void assertLegacyFailure(Runnable call) {
        assertThatThrownBy(call::run).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Extent-pack");
    }

    private static AcceptedSourceSnapshot snapshot(long version, String intent) {
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 9, "s3://bucket/db/t", version,
                "_pangrova/prepared/" + intent + ".manifest", digest("manifest").toByteArray(),
                digest("schema").toByteArray(), 64, "V2", intent, 3, Sha256Digests.sha256Hex("provider scope"));
    }

    private static ByteString digest(String literal) {
        return ByteString.fromHex(Sha256Digests.sha256Hex(literal));
    }
}
