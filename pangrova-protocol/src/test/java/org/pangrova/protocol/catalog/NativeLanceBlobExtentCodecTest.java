package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput;
import org.pangrova.protocol.v2.OriginalArrowInputAllocation;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;
import org.pangrova.protocol.v2.LanceOriginalArrowInputFragment;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobExtentSuccessorWitness;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DatasetScanPartitionsResult;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceBlobDescriptor;
import org.pangrova.protocol.v2.LanceBlobExtentManifestPlan;
import org.pangrova.protocol.v2.LanceBlobExtentManifestResult;
import org.pangrova.protocol.v2.LanceBlobExtentPackReference;
import org.pangrova.protocol.v2.LanceBlobExtentPriorNeed;
import org.pangrova.protocol.v2.LanceBlobExtentProofRequest;
import org.pangrova.protocol.v2.LanceBlobExtentProofResult;
import org.pangrova.protocol.v2.LanceBlobExtentRoot;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LanceBlobPlacement;
import org.pangrova.protocol.v2.LanceBlobPlanRequest;
import org.pangrova.protocol.v2.LanceBlobPlanResult;
import org.pangrova.protocol.v2.LanceBlobReadRequest;
import org.pangrova.protocol.v2.LanceBlobReadResult;
import org.pangrova.protocol.v2.LanceBlobSelection;
import org.pangrova.protocol.v2.LanceOssBlobLocationResult;
import org.pangrova.protocol.v2.LanceOssBlobReadTarget;
import org.pangrova.protocol.v2.LancePartitionObjectRequirement;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exact generated Java typed proof/receipt framing; no provider read or release admission. */
class NativeLanceBlobExtentCodecTest {
    private static final String SCOPE = Sha256Digests.sha256Hex("provider scope");
    private static final SecurityContext SECURITY = SecurityContext.newBuilder().setTenantId("tenant")
            .setPrincipal("reader").build();
    private static final ExecutionOwnerIdentity OWNER = ExecutionOwnerIdentity.newBuilder().setOwnerId("owner")
            .setOwnerIncarnation("incarnation").setFencingToken(1).build();
    private static final LanceOssBlobReadTarget OSS_TARGET = LanceOssBlobReadTarget.newBuilder().setWorkerId("worker")
            .setWorker(WorkerExecutionIdentity.newBuilder()
                    .setAdmissionDomainId("00000000-0000-0000-0000-000000000005")
                    .setIncarnationId("00000000-0000-0000-0000-000000000006")).build();

    @Test
    void currentExtentParentRequiresOriginalDeploymentAndExactScope() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var f = fixture(provider, 3, 4096);
            var accepted = f.selection().getAcceptedSnapshot();
            var current = SourceSnapshotCodec.decodeCurrentExtent(accepted, f.catalog());
            assertThat(SourceSnapshotCodec.encodeExtent(current, f.catalog())).isEqualTo(accepted);
            var unscoped = accepted.toBuilder().clearExactRevisionScopeSha256().build();
            var previous = accepted.toBuilder().setAcceptedOriginCatalogRevision(2).build();
            for (var invalid : List.of(unscoped, previous)) {
                assertThatThrownBy(() -> SourceSnapshotCodec.decodeCurrentExtent(invalid, f.catalog()))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    void exactTypedDataAndManagedPayloadProofsKeepOriginalCellPlanAndRangeForBothProviders() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var f = fixture(provider, 3, 4096);
            boolean oss = provider == StorageType.OSS;
            assertThat(SourceSnapshotCodec.encodeExtent(
                    NativeLanceBlobCodec.requireExtentSelection(f.selection(), f.catalog(), oss), f.catalog()))
                    .isEqualTo(f.selection().getAcceptedSnapshot());
            assertThat(SourceSnapshotCodec.encodeExtent(
                    NativeLanceBlobCodec.requireExtentPlanRequest(planRequest(f), oss), f.catalog()))
                    .isEqualTo(f.selection().getAcceptedSnapshot());
            assertThatThrownBy(() -> NativeLanceBlobCodec.requireRequest(planRequest(f)))
                    .isInstanceOf(IllegalArgumentException.class);
            for (boolean inline : List.of(true, false)) {
                var read = readRequest(f, inline);
                assertThat(SourceSnapshotCodec.encodeExtent(
                        NativeLanceBlobCodec.requireExtentReadRequest(read, oss), f.catalog()))
                        .isEqualTo(f.selection().getAcceptedSnapshot());
                var result = LanceBlobReadResult.newBuilder().setSdkJoined(true)
                        .setSelectionSha256(ProtocolChecksums.sha256(f.selection().toByteArray()))
                        .setPlanSha256(ProtocolChecksums.sha256(read.getOriginalPlan().toByteArray()))
                        .setRangeOffset(2).setData(ByteString.copyFromUtf8("abc")).setBlobSize(6).build();
                NativeLanceBlobCodec.requireExtentResult(read, result, oss);
                assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentResult(read,
                        result.toBuilder().setPlanSha256(ProtocolChecksums.sha256(new byte[]{1})).build(), oss))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentReadRequest(
                        read.toBuilder().clearPayloadMemberProof().build(), oss)).isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentReadRequest(
                        read.toBuilder().setPayloadMemberProof(inline ? f.mediaProof() : f.dataProof()).build(), oss))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentReadRequest(
                        read.toBuilder().setRangeOffset(5).setRangeLength(2).build(), oss))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    void rejectsLegacyMirrorsChangedReceiptRootOrTypedReadWithoutOriginalProof() {
        var f = fixture(StorageType.S3, 3, 4096);
        var selected = f.selection();
        for (var invalid : List.of(
                selected.toBuilder().setCompleteDataObjects(2).build(),
                selected.toBuilder().setCompleteMembershipSha256(ProtocolChecksums.sha256(new byte[]{1})).build(),
                selected.toBuilder().clearMemberProofs().build(),
                selected.toBuilder().setStableRowId(selected.getExtentRoot().getRows()).build(),
                selected.toBuilder().setSelectedMembershipSha256(ProtocolChecksums.sha256(new byte[]{1})).build(),
                selected.toBuilder().setDescriptorObjects(0, selected.getDescriptorObjects(0).toBuilder()
                        .setRevision(selected.getDescriptorObjects(0).getRevision().toBuilder().setVersionId("other"))).build(),
                selected.toBuilder().setExtentRoot(selected.getExtentRoot().toBuilder()
                        .setMemberRootSha256(digest("wrong root"))).build(),
                selected.toBuilder().setMetadataBudgetBytes(12).build())) {
            assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentSelection(invalid, f.catalog(), false))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentSelection(selected, f.catalog(), true))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireRequest(LanceBlobReadRequest.newBuilder()
                .setPayloadMemberProof(f.dataProof()).build())).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Legacy Blob range");
    }

    @Test
    void proofOnlyResultHasOneOriginalOutcomeAndPriorProgressIsBounded() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var f = fixture(provider, 3, 4096);
            boolean oss = provider == StorageType.OSS;
            var request = proofRequest(f);
            assertThat(SourceSnapshotCodec.encodeExtent(
                    NativeLanceBlobCodec.requireExtentProofRequest(request, oss), f.catalog()))
                    .isEqualTo(f.selection().getAcceptedSnapshot());
            var result = LanceBlobExtentProofResult.newBuilder().setSdkJoined(true)
                    .setRequestSha256(ProtocolChecksums.sha256(request.toByteArray()).getDigest())
                    .setMember(f.dataProof()).build();
            NativeLanceBlobCodec.requireExtentProofResult(request, result, oss);
            NativeLanceBlobCodec.requireExtentProofResult(request, result.toBuilder().clearMember().setAbsent(true).build(), oss);
            var previous = fixture(provider, 2, 4096);
            var need = LanceBlobExtentPriorNeed.newBuilder().setVersion(2).setOffset(64).setLength(12)
                    .setReceiptSha256(ProtocolChecksums.sha256(previous.selection().getExtentPack().toByteArray()).getDigest())
                    .setPageSha256(digest("page bytes")).build();
            NativeLanceBlobCodec.requireExtentProofResult(request, result.toBuilder().clearMember().setPrior(need).build(), oss);
            var retry = request.toBuilder().addAncestors(packReference(previous)).build();
            NativeLanceBlobCodec.requireExtentProofRequest(retry, oss);
            var repeated = result.toBuilder().clearMember().setPrior(need)
                    .setRequestSha256(ProtocolChecksums.sha256(retry.toByteArray()).getDigest()).build();
            assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofResult(retry, repeated, oss))
                    .isInstanceOf(IllegalArgumentException.class);
            for (var invalid : List.of(
                    result.toBuilder().setAbsent(true).build(), result.toBuilder().clearMember().build(),
                    result.toBuilder().setRequestSha256(digest("wrong request")).build(),
                    result.toBuilder().setMember(f.mediaProof()).build(),
                    result.toBuilder().setSdkJoined(false).build(),
                    result.toBuilder().clearMember().setPrior(need.toBuilder().setLength(65537)).build(),
                    result.toBuilder().clearMember().setPrior(need.toBuilder().setVersion(3)).build())) {
                assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofResult(request, invalid, oss))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofRequest(request.toBuilder()
                    .addAncestors(packReference(f)).build(), oss)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofRequest(request.toBuilder()
                    .setRelativePath("data/../outside").build(), oss)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void typedRetainedManagedMediaBindsDetachedProofToTheSameAcceptedParent() {
        var f = fixture(StorageType.S3, 3, 4096);
        var selected = f.selection();
        var range = readRequest(f, false);
        var media = OriginalArrowRetainedMediaInput.newBuilder().setSelection(selected)
                .setOriginalPlan(range.getOriginalPlan()).setPayload(range.getPayload())
                .setPayloadMemberProof(range.getPayloadMemberProof()).setRangeOffset(2).setRangeLength(3)
                .setRangeSha256(ProtocolChecksums.sha256(new byte[]{1, 2, 3}))
                .setDestinationColumn("payload").setExecutionId("query")
                .setSourceHoldId(SnapshotPinOwner.forOriginalRetainedMedia("query").id()).build();
        var allocation = OriginalArrowInputAllocation.newBuilder().setMaximumRows(1)
                .addWriteColumnNames("payload").setRetainedMedia(media).build();
        var write = LanceWriteBinding.newBuilder().setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                .setCatalog(f.catalog()).setBaseSnapshot(selected.getAcceptedSnapshot())
                .setOriginalInputAllocation(allocation).build();
        var closure = AcceptedSourceClosure.extentPack(f.snapshot(),
                NativeDatasetReadReceiptCodec.decodeObject(f.snapshot().datasetUri(), selected.getManifest()),
                selected.getExtentRoot(),
                NativeDatasetReadReceiptCodec.decodeObject(f.snapshot().datasetUri(), selected.getExtentPack()));
        var parent = LanceBlobExtentSuccessorParent.original(f.snapshot(), closure,
                selected.getSemanticSchemaSha256().getDigest(), f.catalog());
        assertThat(SourceSnapshotCodec.encodeExtent(NativeLanceBlobCodec.requireOriginalInput(media, write), f.catalog()))
                .isEqualTo(selected.getAcceptedSnapshot());
        NativeLanceBlobCodec.requireOriginalExtentInputParent(media, write, parent);
        var stage = LanceBlobStageInputRequest.newBuilder().setClosureProfileValue(2).setRows(1)
                .setInputObjectBytes(24).setStageBytes(27).setAllocation(allocation).setAppendBase(parent.wire())
                .addWinners(LanceOriginalArrowInputFragment.newBuilder().setRowsWritten(1).setInputBytes(24)).build();
        NativeLanceBlobCodec.requireOriginalExtentStageInput(stage, f.catalog(), "query", parent.wire());
        NativeLanceBlobCodec.requireOriginalExtentMediaCandidate(media, f.catalog(), "query", parent.wire());
        var issued = stage.toBuilder().setMetadataBytes(LanceBlobCandidateCodec.MAX_METADATA_BYTES)
                .setPublicationIntentSha256(digest("new typed media intent")).build();
        var envelope = LanceBlobStageControlRequest.newBuilder().setClosureProfileValue(2)
                .setCatalog(f.catalog()).setSecurity(SECURITY).setExecutionId("query").setExecutionOwner(OWNER)
                .setControlEpoch(1).setDeadlineEpochMs(1000).setInvocationId("b".repeat(32))
                .setPublicationIntentSha256(issued.getPublicationIntentSha256())
                .setDatasetUri(f.snapshot().datasetUri()).setExactRevisionScopeSha256(ByteString.fromHex(SCOPE))
                .setInput(issued).setRequestSha256(ProtocolChecksums.sha256(issued.toByteArray()).getDigest())
                .setExtentSuccessorWitness(LanceBlobExtentSuccessorWitness.newBuilder()
                        .addTailReceipts(range.getPayload()).addTailProofs(f.mediaProof())
                        .addTailReceipts(selected.getDescriptorObjects(0)).addTailProofs(f.dataProof())).build();
        LanceBlobStageControlCodec.requireRequest(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_BLOB_STAGE_PREPARE,
                envelope);
        var reference = media.toBuilder().setExternalReference(true).build();
        NativeLanceBlobCodec.requireOriginalInput(reference, write);
        NativeLanceBlobCodec.requireOriginalExtentInputParent(reference, write, parent);
        NativeLanceBlobCodec.requireOriginalExtentMediaCandidate(reference, f.catalog(), "query", parent.wire());
        var inline = readRequest(f, true);
        var inlineMedia = media.toBuilder().setOriginalPlan(inline.getOriginalPlan()).setPayload(inline.getPayload())
                .clearPayloadMemberProof().build();
        NativeLanceBlobCodec.requireOriginalInput(inlineMedia, write);
        NativeLanceBlobCodec.requireOriginalExtentMediaCandidate(inlineMedia, f.catalog(), "query", parent.wire());
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireOriginalInput(
                inlineMedia.toBuilder().setPayloadMemberProof(f.dataProof()).build(), write))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original DATA carrier proof");
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireOriginalInput(
                inlineMedia.toBuilder().setPayload(range.getPayload()).build(), write))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireOriginalInput(
                inlineMedia.toBuilder().setExternalReference(true).build(), write))
                .isInstanceOf(IllegalArgumentException.class);
        for (var invalid : List.of(media.toBuilder().clearPayloadMemberProof().build(),
                media.toBuilder().setPayloadMemberProof(f.dataProof()).build(),
                media.toBuilder().setPayloadMemberProof(f.mediaProof().toBuilder()
                        .setSparseProof(ByteString.copyFrom(new byte[]{0, 0}))).build(),
                media.toBuilder().setPayload(selected.getDescriptorObjects(0)).build(),
                media.toBuilder().setRangeLength(5).build(),
                media.toBuilder().setSourceHoldId("other").build())) {
            assertThatThrownBy(() -> NativeLanceBlobCodec.requireOriginalInput(invalid, write))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireOriginalExtentStageInput(
                stage.toBuilder().setStageBytes(26).build(), f.catalog(), "query", parent.wire()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireOriginalExtentMediaCandidate(media, f.catalog(),
                "query", parent.wire().toBuilder().setExtentPack(selected.getManifest()).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireOriginalExtentMediaCandidate(media, f.catalog(),
                "foreign-execution", parent.wire())).isInstanceOf(IllegalArgumentException.class);
        var legacy = selected.toBuilder().setClosureProfileValue(0)
                .setAcceptedSnapshot(selected.getAcceptedSnapshot().toBuilder().setClosureProfileValue(0)).build();
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireOriginalInput(
                media.toBuilder().setSelection(legacy).build(),
                write.toBuilder().setBaseSnapshot(legacy.getAcceptedSnapshot()).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Legacy retained Blob");
        var oss = fixture(StorageType.OSS, 3, 4096);
        var ossRange = readRequest(oss, false);
        var ossMedia = media.toBuilder().setSelection(oss.selection()).setOriginalPlan(ossRange.getOriginalPlan())
                .setPayload(ossRange.getPayload()).setPayloadMemberProof(ossRange.getPayloadMemberProof()).build();
        var ossWrite = write.toBuilder().setCatalog(oss.catalog())
                .setBaseSnapshot(oss.selection().getAcceptedSnapshot()).build();
        assertThat(SourceSnapshotCodec.encodeExtent(NativeLanceBlobCodec.requireOriginalInput(ossMedia, ossWrite),
                oss.catalog())).isEqualTo(oss.selection().getAcceptedSnapshot());
        var ossInline = readRequest(oss, true);
        var ossInlineMedia = ossMedia.toBuilder().setOriginalPlan(ossInline.getOriginalPlan())
                .setPayload(ossInline.getPayload()).clearPayloadMemberProof().build();
        NativeLanceBlobCodec.requireOriginalInput(ossInlineMedia, ossWrite);
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireOriginalInput(
                ossMedia.toBuilder().setExternalReference(true).build(), ossWrite))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("original provider mode");
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireOriginalInput(
                ossInlineMedia.toBuilder().setPayloadMemberProof(oss.dataProof()).build(), ossWrite))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireOriginalInput(
                ossMedia.toBuilder().setPayloadMemberProof(f.mediaProof().toBuilder()
                        .setRelativePath("data/other.lance")).build(), ossWrite))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void directGenesisIsAnExactPriorOfVersionTwoInBothProofModes() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            boolean oss = provider == StorageType.OSS;
            var genesis = fixture(provider, 1, 4096);
            var current = fixture(provider, 2, 4096);
            var ref = packReference(current).toBuilder()
                    .setRoot(current.selection().getExtentRoot().toBuilder()
                            .setParentPackSha256(genesis.selection().getExtentRoot().getPackSha256())).build();
            var need = LanceBlobExtentPriorNeed.newBuilder().setVersion(1).setOffset(64).setLength(12)
                    .setReceiptSha256(ProtocolChecksums.sha256(genesis.selection().getExtentPack().toByteArray()).getDigest())
                    .setPageSha256(digest("genesis page bytes")).build();
            for (boolean successor : List.of(false, true)) {
                var request = proofRequest(current).toBuilder().setCurrent(ref);
                if (successor) request.clearRelativePath().setSuccessorDependencies(true);
                var initial = request.build();
                var result = LanceBlobExtentProofResult.newBuilder().setSdkJoined(true).setPrior(need)
                        .setRequestSha256(ProtocolChecksums.sha256(initial.toByteArray()).getDigest());
                NativeLanceBlobCodec.requireExtentProofResult(initial, result.build(), oss);
                for (var invalid : List.of(need.toBuilder().setVersion(0).build(),
                        need.toBuilder().setVersion(2).build(), need.toBuilder().clearReceiptSha256().build(),
                        need.toBuilder().clearPageSha256().build(), need.toBuilder().setLength(65537).build())) {
                    assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofResult(initial,
                            result.clone().setPrior(invalid).build(), oss)).isInstanceOf(IllegalArgumentException.class);
                }
                var joined = request.addAncestors(packReference(genesis)).build();
                NativeLanceBlobCodec.requireExtentProofRequest(joined, oss);
                var repeated = result.setRequestSha256(ProtocolChecksums.sha256(joined.toByteArray()).getDigest()).build();
                assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofResult(joined, repeated, oss))
                        .isInstanceOf(IllegalArgumentException.class);
                NativeLanceBlobCodec.requireExtentProofResult(joined, result.clearPrior()
                        .setDependenciesComplete(successor).setAbsent(!successor).build(), oss);
            }
        }
    }

    @Test
    void successorDependenciesUseDistinctHistoricalPacksRatherThanSingleDescendingPath() {
        var f = fixture(StorageType.S3, 5, 4096);
        var older = fixture(StorageType.S3, 2, 4096);
        var sibling = fixture(StorageType.S3, 4, 4096);
        var request = proofRequest(f).toBuilder().clearRelativePath().setSuccessorDependencies(true)
                .addAncestors(packReference(older)).build();
        var need = LanceBlobExtentPriorNeed.newBuilder().setVersion(4).setOffset(64).setLength(12)
                .setReceiptSha256(ProtocolChecksums.sha256(sibling.selection().getExtentPack().toByteArray()).getDigest())
                .setPageSha256(digest("page bytes")).build();
        var result = LanceBlobExtentProofResult.newBuilder().setSdkJoined(true)
                .setRequestSha256(ProtocolChecksums.sha256(request.toByteArray()).getDigest());
        NativeLanceBlobCodec.requireExtentProofResult(request, result.setPrior(need).build(), false);
        var joined = request.toBuilder().addAncestors(packReference(sibling)).build();
        result.setRequestSha256(ProtocolChecksums.sha256(joined.toByteArray()).getDigest());
        NativeLanceBlobCodec.requireExtentProofRequest(joined, false);
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofResult(joined, result.build(), false))
                .isInstanceOf(IllegalArgumentException.class);
        NativeLanceBlobCodec.requireExtentProofResult(joined,
                result.clearPrior().setDependenciesComplete(true).build(), false);
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofRequest(
                joined.toBuilder().addAncestors(packReference(older)).build(), false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofRequest(
                joined.toBuilder().setRelativePath("data/carrier.lance").build(), false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofResult(joined,
                result.setDependenciesComplete(false).setAbsent(true).build(), false))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void allAncestorPacksTogetherStayWithinOriginalMetadataGrant() {
        var f = fixture(StorageType.S3, 11, 1024 * 1024);
        var request = proofRequest(f).toBuilder();
        for (int version = 10; version >= 4; version--) {
            request.addAncestors(packReference(fixture(StorageType.S3, version, 1024 * 1024)));
        }
        NativeLanceBlobCodec.requireExtentProofRequest(request.build(), false);
        request.addAncestors(packReference(fixture(StorageType.S3, 3, 1024 * 1024)));
        assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofRequest(request.build(), false))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void canonicalSelectionAndManifestOnlyLocatorUseTheExactOriginalHeldSource() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var f = fixture(provider, 3, 4096);
            boolean oss = provider == StorageType.OSS;
            var held = held(f);
            var selection = f.selection();
            var selected = new SourceExactClosureAuthority.ExtentSelectedMembers(
                    held, List.of(f.dataProof()), List.of(f.data()));
            assertThat(NativeLanceBlobCodec.bindExtent(held, f.catalog(), 4, 2, 5, "payload",
                    selected, selection.getMetadataBudgetBytes(), selection.getDecodedByteBudget(),
                    selection.getObjectReadBudgetBytes(), selection.getExtentRoleSha256())).isEqualTo(selection);
            assertThat(NativeLanceBlobCodec.extentPackReference(held, f.catalog(), true))
                    .isEqualTo(packReference(f));
            assertThat(NativeLanceBlobCodec.extentManifestReceipt(held)).isEqualTo(selection.getManifest());
            var reference = NativeLanceBlobCodec.extentPackReference(held, f.catalog(), false);
            assertThat(reference.hasPack()).isFalse();
            var plan = LanceBlobExtentManifestPlan.newBuilder().setManifest(selection.getManifest())
                    .setStableRowId(5).setPageSize(1).setMaxFragments(8).build();
            var request = proofRequest(f).toBuilder().clearRelativePath().setCurrent(reference)
                    .setManifestPlan(plan).build();
            NativeLanceBlobCodec.requireExtentProofRequest(request, oss);
            var partition = partition(f, 4);
            var scan = scan(f).addPartitions(partition)
                    .setOriginalOssBlobLocation(LanceOssBlobLocationResult.newBuilder().setRowOrdinal(5)
                            .setPhysicalOffset(2).setInspectedFragments(2)).build();
            var value = LanceBlobExtentManifestResult.newBuilder().setScan(scan)
                    .setSemanticSchemaSha256(held.semanticSchemaSha256()).setBlobFieldName("payload")
                    .addDescriptorObjects(LancePartitionObjectRequirement.newBuilder()
                            .setRelativePath("data/carrier.lance").setExpectedSizeBytes(100)).build();
            var result = manifestResult(request, value);
            NativeLanceBlobCodec.requireExtentProofResult(request, result, oss);
            assertThat(NativeLanceBlobCodec.extentManifestConsumedBytes(result)).isEqualTo(64);
            var noActualBytes = manifestResult(request, value.toBuilder().setScan(
                    scan.toBuilder().clearRetainedMetadataReadBytes()).build());
            NativeLanceBlobCodec.requireExtentProofResult(request, noActualBytes, oss);
            assertThat(NativeLanceBlobCodec.extentManifestConsumedBytes(noActualBytes))
                    .isEqualTo(NativeLanceBlobCodec.MAX_METADATA_BYTES);
            for (var invalid : List.of(request.toBuilder().setCurrent(packReference(f)).build(),
                    request.toBuilder().setRelativePath("data/carrier.lance").build(),
                    request.toBuilder().addAncestors(packReference(fixture(provider, 2, 4096))).build(),
                    request.toBuilder().setManifestPlan(plan.toBuilder().setHasCursor(true)).build(),
                    request.toBuilder().setManifestPlan(plan.toBuilder().setMaxFragments(100001)).build(),
                    request.toBuilder().setManifestPlan(plan.toBuilder().setManifest(selection.getExtentPack()))
                            .build())) {
                assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofRequest(invalid, oss))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            for (var invalid : List.of(value.toBuilder().clearSemanticSchemaSha256().build(),
                    value.toBuilder().clearBlobFieldName().build(),
                    value.toBuilder().setBlobFieldName("x".repeat(1025)).build(),
                    value.toBuilder().setScan(scan.toBuilder().setOriginalOssBlobLocation(
                            scan.getOriginalOssBlobLocation().toBuilder().setPhysicalOffset(3))).build(),
                    value.toBuilder().clearDescriptorObjects().build(),
                    value.toBuilder().setDescriptorObjects(0, value.getDescriptorObjects(0).toBuilder()
                            .setRelativePath("_blobs/media")).build(),
                    value.toBuilder().setScan(scan.toBuilder().setRetainedMetadataReadBytes(63)).build(),
                    value.toBuilder().setScan(scan.toBuilder().setRetainedManifest(selection.getExtentPack())).build())) {
                assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofResult(
                        request, manifestResult(request, invalid), oss)).isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    void typedOrdinaryPartitionReceiptsPreserveExactProjectionSparseMembersAndOriginalManifest() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var f = fixture(provider, 3, 4096);
            var held = held(f);
            var partition = partition(f, 4);
            var role = f.selection().getExtentRoleSha256();
            var manifest = NativeLanceExtentPartitionCodec.manifestOnly(partition, held, role);
            NativeLanceExtentPartitionCodec.requireManifest(manifest);
            var requirements = new NativeDatasetReadReceiptPort.Requirements(
                    org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(f.snapshot()),
                    partition.getPartitionId(), partition.getPhysicalRows(),
                    List.of(new NativeDatasetReadReceiptPort.ObjectRequirement("data/carrier.lance", 100)));
            var selected = new SourceExactClosureAuthority.ExtentSelectedMembers(
                    held, List.of(f.dataProof()), List.of(f.data()));
            var bound = NativeLanceExtentPartitionCodec.bindSelected(manifest, requirements, selected, List.of("id"));
            assertThat(NativeLanceExtentPartitionCodec.requireSelected(bound).objects()).containsExactly(f.data());
            assertThat(bound.getExactReadReceipts().getPhysicalProjectionList()).containsExactly("id");
            var receipt = bound.getExactReadReceipts();
            assertThat(receipt.getCompleteDataObjects()).isZero();
            assertThat(receipt.hasCompleteMembershipSha256()).isFalse();
            for (var invalid : List.of(receipt.toBuilder().clearExtentRoleSha256().build(),
                    receipt.toBuilder().setCompleteDataObjects(1).build(),
                    receipt.toBuilder().clearMemberProofs().build(),
                    receipt.toBuilder().setMemberProofs(0, f.mediaProof()).build(),
                    receipt.toBuilder().clearPhysicalProjection().build(),
                    receipt.toBuilder().setObjects(0, f.selection().getExtentPack()).build())) {
                assertThatThrownBy(() -> NativeLanceExtentPartitionCodec.requireSelected(
                        bound.toBuilder().setExactReadReceipts(invalid).build()))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> NativeLanceExtentPartitionCodec.requireManifest(bound))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> NativeLanceExtentPartitionCodec.requireSelected(manifest))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> NativeLanceExtentPartitionCodec.bindSelected(manifest,
                    new NativeDatasetReadReceiptPort.Requirements(requirements.publication(), requirements.partitionId(),
                            requirements.physicalRows(), List.of()), selected, List.of("id")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> LanceBlobExtentProfile.requireLegacyReceipts(
                    receipt.toBuilder().setClosureProfileValue(0).clearExtentRoot().clearExtentPack()
                            .clearMemberProofs().build())).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void exactOrdinaryTypedGroupKeepsOneSourceRoleAndBoundedOriginalReadGrant() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var f = fixture(provider, 3, 4096);
            var first = typedSplit(f, 1);
            var second = typedSplit(f, 2);
            var scalar = io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64.newBuilder()
                    .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)).build();
            var schema = io.substrait.proto.NamedStruct.newBuilder().addNames("id")
                    .setStruct(io.substrait.proto.Type.Struct.newBuilder().addTypes(scalar));
            var read = io.substrait.proto.Rel.newBuilder().setRead(io.substrait.proto.ReadRel.newBuilder()
                    .setBaseSchema(schema).setNamedTable(io.substrait.proto.ReadRel.NamedTable.newBuilder()
                            .addAllNames(List.of("lake", "db", "t"))));
            var plan = io.substrait.proto.Plan.newBuilder()
                    .setVersion(org.pangrova.protocol.substrait.SubstraitProtocolVersion.build())
                    .addRelations(io.substrait.proto.PlanRel.newBuilder().setRoot(
                            io.substrait.proto.RelRoot.newBuilder().setInput(read).addNames("id"))).build();
            var task = org.pangrova.protocol.v2.TaskRequest.newBuilder()
                    .setTaskKind(org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ)
                    .setSecurity(SECURITY).setSubstraitPlan(plan.toByteString()).setDeadlineEpochMs(1000)
                    .addSplits(first).addSplits(second);
            task.getResourceGrantBuilder().setNativeMemoryBytes(1024).setObjectStoreReadBytes(328);
            assertThat(SourceSnapshotCodec.encodeExtent(
                    NativeLanceExtentPartitionCodec.requireTask(task.build()), f.catalog()))
                    .isEqualTo(f.selection().getAcceptedSnapshot());
            assertThatThrownBy(() -> NativeLanceExtentPartitionCodec.requireTask(task.clone()
                    .setSplits(1, first).build())).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> NativeLanceExtentPartitionCodec.requireTask(task.clone()
                    .setSplits(1, typedSplit(fixture(provider, 4, 4096), 2)).build()))
                    .isInstanceOf(IllegalArgumentException.class);
            var narrow = task.clone();
            narrow.getResourceGrantBuilder().setObjectStoreReadBytes(327);
            assertThatThrownBy(() -> NativeLanceExtentPartitionCodec.requireTask(narrow.build()))
                    .isInstanceOf(IllegalArgumentException.class);
            var changed = task.clone();
            changed.getSplitsBuilder(1).getFileDetailBuilder().getScanPartitionBuilder()
                    .getExactReadReceiptsBuilder().setExtentRoleSha256(digest("other role"));
            assertThatThrownBy(() -> NativeLanceExtentPartitionCodec.requireTask(changed.build()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static org.pangrova.protocol.v2.DataSplit typedSplit(Fixture f, long id) {
        var partition = partition(f, id);
        var manifest = NativeLanceExtentPartitionCodec.manifestOnly(partition, held(f),
                f.selection().getExtentRoleSha256());
        var requirements = new NativeDatasetReadReceiptPort.Requirements(
                org.pangrova.connector.api.metadata.SourceRetentionIdentity.from(f.snapshot()), id,
                partition.getPhysicalRows(),
                List.of(new NativeDatasetReadReceiptPort.ObjectRequirement("data/carrier.lance", 100)));
        var selected = new SourceExactClosureAuthority.ExtentSelectedMembers(
                held(f), List.of(f.dataProof()), List.of(f.data()));
        var bound = NativeLanceExtentPartitionCodec.bindSelected(manifest, requirements, selected, List.of("id"));
        var source = f.snapshot();
        return org.pangrova.protocol.source.DataSplitProtoCodec.buildFileSplit(
                new org.pangrova.protocol.source.DataSplitProtoCodec.FileSplitInput("lance", "lake.db.t",
                        Long.toString(source.version()), source.tableId() + ":" + source.version() + ":" + id,
                        source.datasetUri(), 0, 0, java.util.Map.of(),
                        org.pangrova.protocol.v2.FileSplitDetail.newBuilder()
                                .setFileFormat(org.pangrova.protocol.v2.FileFormat.FILE_FORMAT_LANCE)
                                .setScanPartition(bound).build())).toBuilder().setCatalog(f.catalog()).build();
    }

    @Test
    void manifestPageReturnsOnlyOrderedExactPhysicalPartitionsAndOriginalSemanticIdentity() {
        var f = fixture(StorageType.S3, 3, 4096);
        var held = held(f);
        var request = proofRequest(f).toBuilder().clearRelativePath()
                .setCurrent(NativeLanceBlobCodec.extentPackReference(held, f.catalog(), false))
                .setManifestPlan(LanceBlobExtentManifestPlan.newBuilder().setManifest(f.selection().getManifest())
                        .setPageSize(2).setHasCursor(true).setAfterPartitionId(1)).build();
        var scan = scan(f).addPartitions(partition(f, 2)).addPartitions(partition(f, 3))
                .setHasMore(true).setNextPartitionId(3).build();
        var value = LanceBlobExtentManifestResult.newBuilder().setScan(scan)
                .setSemanticSchemaSha256(held.semanticSchemaSha256()).setBlobFieldName("payload").build();
        NativeLanceBlobCodec.requireExtentProofResult(request, manifestResult(request, value), false);
        for (var invalid : List.of(value.toBuilder().clearSemanticSchemaSha256().build(),
                value.toBuilder().setScan(scan.toBuilder().setNextPartitionId(4)).build(),
                value.toBuilder().setScan(scan.toBuilder().setPartitions(0, partition(f, 1))).build(),
                value.toBuilder().setScan(scan.toBuilder().setPartitions(1, partition(f, 2))).build(),
                value.toBuilder().addDescriptorObjects(LancePartitionObjectRequirement.newBuilder()
                        .setRelativePath("data/carrier.lance")).build())) {
            assertThatThrownBy(() -> NativeLanceBlobCodec.requireExtentProofResult(
                    request, manifestResult(request, invalid), false)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static SourceExactClosureAuthority.ExtentReadSnapshot held(Fixture f) {
        var ref = f.snapshot();
        var table = new SourceTableState(new SourceTableKey(ref.tenant(), new SchemaTableName("db", "t")),
                ref.tableId(), ref.datasetUri(), ref.generation(), 3, ref.version(),
                f.selection().getExtentRoot().getRows(), ref.schemaSha256(), new byte[]{1});
        var manifest = NativeDatasetReadReceiptCodec.decodeObject(ref.datasetUri(), f.selection().getManifest());
        var pack = NativeDatasetReadReceiptCodec.decodeObject(ref.datasetUri(), f.selection().getExtentPack());
        var closure = AcceptedSourceClosure.extentPack(ref, manifest, f.selection().getExtentRoot(), pack);
        return new SourceExactClosureAuthority.ExtentReadSnapshot(new SourceSnapshot(table, ref), closure,
                f.selection().getSemanticSchemaSha256().getDigest());
    }

    private static ScanPartitionDetail partition(Fixture f, long partitionId) {
        var accepted = f.selection().getAcceptedSnapshot();
        return ScanPartitionDetail.newBuilder().setPartitionId(partitionId).setPhysicalRows(3).setVisibleRows(3)
                .setAcceptedSnapshot(accepted).setManifestSha256(accepted.getManifestSha256())
                .setPhysicalSchemaSha256(accepted.getPhysicalSchemaSha256()).build();
    }

    private static DatasetScanPartitionsResult.Builder scan(Fixture f) {
        var accepted = f.selection().getAcceptedSnapshot();
        return DatasetScanPartitionsResult.newBuilder().setVersion(f.snapshot().version()).setTotalPartitions(5)
                .setAcceptedSnapshot(accepted).setManifestSha256(accepted.getManifestSha256())
                .setPhysicalSchemaSha256(accepted.getPhysicalSchemaSha256())
                .setRetainedManifest(f.selection().getManifest()).setRetainedMetadataReadBytes(64);
    }

    private static LanceBlobExtentProofResult manifestResult(LanceBlobExtentProofRequest request,
            LanceBlobExtentManifestResult value) {
        return LanceBlobExtentProofResult.newBuilder().setSdkJoined(true)
                .setRequestSha256(ProtocolChecksums.sha256(request.toByteArray()).getDigest())
                .setManifestPlan(value).build();
    }

    private record Fixture(StorageType provider, CatalogExecutionBinding catalog,
            AcceptedSourceSnapshot snapshot, LanceBlobSelection selection, ExactReceipt data, ExactReceipt media,
            LanceBlobMemberProof dataProof, LanceBlobMemberProof mediaProof) {}

    private static Fixture fixture(StorageType provider, long version, long packBytes) {
        String uri = provider.name().toLowerCase(java.util.Locale.ROOT) + "://bucket/db/t";
        var deployment = new SourceCatalogDeployment("lake", "incarnation", 3);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(deployment.catalog())
                .setCatalogIncarnationId(deployment.incarnation()).setCatalogRevision(deployment.revision())
                .setConnectorProvider("lance").setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[]{1})).build();
        String intent = Sha256Digests.sha256Hex("original version " + version);
        String manifest = "_pangrova/prepared/" + intent + ".manifest";
        var snapshot = new AcceptedSourceSnapshot(deployment, "tenant", "table", 9, uri, version, manifest,
                digest("manifest " + version).toByteArray(), digest("schema").toByteArray(), 64, "V2", intent, 3, SCOPE);
        var data = exact(provider, uri, "data/carrier.lance", 100, "carrier", "carrier-version");
        var media = exact(provider, uri, "_blobs/media", 100, "media", "media-version");
        var stable = LanceBlobExtentProfile.sourceScope(snapshot);
        var dataProof = proof(data, 3, stable, media, 4, uri);
        var mediaProof = proof(media, 4, stable, data, 3, uri);
        var dataWire = NativeDatasetReadReceiptCodec.encodeObject(uri, data);
        var mediaWire = NativeDatasetReadReceiptCodec.encodeObject(uri, media);
        byte[] memberRoot = LanceBlobMemberProofVerifier.commitment(stable, version, HexFormat.of().parseHex(intent),
                2, 200, dataProof, 100, dataWire);
        assertThat(LanceBlobMemberProofVerifier.commitment(stable, version, HexFormat.of().parseHex(intent),
                2, 200, mediaProof, 100, mediaWire)).isEqualTo(memberRoot);
        String packContent = "pack " + version;
        var root = LanceBlobExtentRoot.newBuilder().setFormatVersion(1).setVersion(version).setRows(version == 1 ? 257 : 8193)
                .setSourceScopeSha256(ByteString.copyFrom(stable)).setPublicationIntentSha256(ByteString.fromHex(intent))
                .setDataObjects(2).setDataBytes(200).setBlobFieldId(0).setRowRootSha256(digest("rows " + version))
                .setMemberRootSha256(ByteString.copyFrom(memberRoot)).setPackIndexSha256(digest("index " + version))
                .setPackIndexBytes(12).setPackBytes(packBytes).setPackSha256(digest(packContent))
                .setParentPackSha256(version > 2 ? digest("pack " + (version - 1)) : ByteString.EMPTY).build();
        var scope = new CatalogObjectMembership.Scope(SCOPE, uri);
        var selected = CatalogObjectMembership.verifyExact(scope,
                List.of(new CatalogObjectMembership.Required(data.uri(), 100)).iterator(), List.of(data).iterator());
        var pack = exact(provider, uri, "_pangrova/blob-extents/" + intent + "/"
                + Sha256Digests.sha256Hex(packContent) + ".bin", packBytes, packContent, "pack-version");
        var selection = LanceBlobSelection.newBuilder().setClosureProfileValue(2)
                .setExtentRoleSha256(digest("extent role"))
                .setAcceptedSnapshot(SourceSnapshotCodec.encodeExtent(snapshot, catalog)).setExtentRoot(root)
                .setExtentPack(NativeDatasetReadReceiptCodec.encodeObject(uri, pack))
                .setManifest(NativeDatasetReadReceiptCodec.encodeObject(uri,
                        exact(provider, uri, manifest, 64, "manifest " + version, "manifest-version")))
                .setSemanticSchemaSha256(ProtocolChecksums.sha256(new byte[]{1})).setFieldId(0).setFieldName("payload")
                .setPartitionId(4).setPhysicalOffset(2).setStableRowId(5)
                .setMetadataBudgetBytes(NativeLanceBlobCodec.MAX_METADATA_BYTES)
                .setDecodedByteBudget(65536).setObjectReadBudgetBytes(65536).addDescriptorObjects(dataWire)
                .addMemberProofs(dataProof).setSelectedMembershipSha256(NativeDatasetReadReceiptCodec.checksum(
                        selected.digest(scope))).build();
        return new Fixture(provider, catalog, snapshot, selection, data, media, dataProof, mediaProof);
    }

    private static LanceBlobPlanRequest planRequest(Fixture f) {
        var request = LanceBlobPlanRequest.newBuilder().setCatalog(f.catalog()).setSecurity(SECURITY).setExecutionId("query")
                .setExecutionOwner(OWNER).setControlEpoch(1).setDeadlineEpochMs(1000).setSelection(f.selection());
        if (f.provider() == StorageType.OSS) request.setOriginalOssBlobTarget(OSS_TARGET);
        return request.build();
    }

    private static LanceBlobReadRequest readRequest(Fixture f, boolean inline) {
        var receipt = inline ? f.data() : f.media();
        var descriptor = LanceBlobDescriptor.newBuilder().setPlacement(inline
                        ? LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE : LanceBlobPlacement.LANCE_BLOB_PLACEMENT_MANAGED)
                .setRelativePath(inline ? "data/carrier.lance" : "_blobs/media").setObjectOffset(10).setLength(6)
                .setExpectedObjectBytes(100);
        var plan = LanceBlobPlanResult.newBuilder().setSdkJoined(true).setFieldName("payload")
                .setSelectionSha256(ProtocolChecksums.sha256(f.selection().toByteArray())).setBlobDescriptor(descriptor);
        var request = LanceBlobReadRequest.newBuilder().setCatalog(f.catalog()).setSecurity(SECURITY).setExecutionId("query")
                .setExecutionOwner(OWNER).setControlEpoch(1).setDeadlineEpochMs(1000).setSelection(f.selection())
                .setOriginalPlan(plan).setPayload(NativeDatasetReadReceiptCodec.encodeObject(f.snapshot().datasetUri(), receipt))
                .setPayloadMemberProof(inline ? f.dataProof() : f.mediaProof()).setRangeOffset(2).setRangeLength(3);
        if (f.provider() == StorageType.OSS) request.setOriginalOssBlobTarget(OSS_TARGET);
        return request.build();
    }

    private static LanceBlobExtentPackReference packReference(Fixture f) {
        return LanceBlobExtentPackReference.newBuilder().setSnapshot(f.selection().getAcceptedSnapshot())
                .setRoot(f.selection().getExtentRoot()).setPack(f.selection().getExtentPack()).build();
    }

    private static LanceBlobExtentProofRequest proofRequest(Fixture f) {
        var request = LanceBlobExtentProofRequest.newBuilder().setCatalog(f.catalog()).setSecurity(SECURITY)
                .setExtentRoleSha256(digest("extent role"))
                .setExecutionId("query").setExecutionOwner(OWNER).setControlEpoch(1).setDeadlineEpochMs(1000)
                .setCurrent(packReference(f)).setRelativePath("data/carrier.lance");
        if (f.provider() == StorageType.OSS) request.setOriginalOssBlobTarget(OSS_TARGET);
        return request.build();
    }

    private static ExactReceipt exact(StorageType provider, String uri, String path, long bytes,
            String content, String revision) {
        return new ExactReceipt(uri + "/" + path, new ExactObjectRevision(provider, SCOPE, "db/t/" + path, revision, bytes),
                Sha256Digests.sha256Hex(content));
    }

    private static LanceBlobMemberProof proof(ExactReceipt own, int role, byte[] stable, ExactReceipt other,
            int otherRole, String uri) {
        String ownPath = own.uri().substring(uri.length() + 1);
        String otherPath = other.uri().substring(uri.length() + 1);
        byte[] ownKey = key(stable, ownPath);
        byte[] otherKey = key(stable, otherPath);
        byte[] sibling = hash(domain("member-leaf"), otherKey, new byte[]{(byte) otherRole},
                number(1), digest("creator").toByteArray(), number(other.revision().sizeBytes()),
                hash(NativeDatasetReadReceiptCodec.encodeObject(uri, other).toByteArray()));
        int divergence = 0;
        while (bit(ownKey, divergence) == bit(otherKey, divergence)) divergence++;
        byte[][] empty = new byte[257][];
        empty[256] = hash(domain("member-empty"));
        for (int depth = 255; depth >= 0; depth--) {
            empty[depth] = branch(depth, empty[depth + 1], empty[depth + 1]);
            if (depth > divergence) {
                sibling = bit(otherKey, depth)
                        ? branch(depth, empty[depth + 1], sibling) : branch(depth, sibling, empty[depth + 1]);
            }
        }
        return LanceBlobMemberProof.newBuilder().setRelativePath(ownPath).setRole(role).setCreatedVersion(1)
                .setCreatedIntentSha256(digest("creator")).setSparseProof(ByteString.copyFrom(ByteBuffer.allocate(36)
                        .putShort((short) 1).putShort((short) divergence).put(sibling).array())).build();
    }

    private static boolean bit(byte[] key, int depth) { return (key[depth / 8] & (128 >>> (depth % 8))) != 0; }
    private static byte[] key(byte[] scope, String path) {
        byte[] bytes = path.getBytes(StandardCharsets.UTF_8);
        return hash(domain("member-key"), scope, ByteBuffer.allocate(4).putInt(bytes.length).array(), bytes);
    }
    private static byte[] branch(int depth, byte[] left, byte[] right) {
        return hash(domain("member-node"), ByteBuffer.allocate(2).putShort((short) depth).array(), left, right);
    }
    private static byte[] number(long value) { return ByteBuffer.allocate(8).putLong(value).array(); }
    private static byte[] domain(String value) {
        return ("pangrova.lance.managed-blob." + value + ".candidate.v1\0").getBytes(StandardCharsets.UTF_8);
    }
    private static byte[] hash(byte[]... parts) {
        var hash = Sha256Digests.sha256();
        for (var part : parts) hash.update(part);
        return hash.digest();
    }
    private static ByteString digest(String value) { return ByteString.fromHex(Sha256Digests.sha256Hex(value)); }
}
