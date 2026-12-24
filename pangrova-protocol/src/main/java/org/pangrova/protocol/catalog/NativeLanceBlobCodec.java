package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceBlobDescriptor;
import org.pangrova.protocol.v2.LanceBlobPlacement;
import org.pangrova.protocol.v2.LanceBlobPlanRequest;
import org.pangrova.protocol.v2.LanceBlobPlanResult;
import org.pangrova.protocol.v2.LanceBlobReadRequest;
import org.pangrova.protocol.v2.LanceBlobReadResult;
import org.pangrova.protocol.v2.LanceBlobSelection;
import org.pangrova.protocol.v2.LanceOssBlobReadTarget;
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput;

import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.BlobFieldAdmission;

import java.util.List;
import java.util.Optional;

/** Exact retained media-cell requests; only the original authority hydrates physical object revisions. */
public final class NativeLanceBlobCodec {
    public static final long MAX_METADATA_BYTES = 8L * 1024 * 1024;
    public static final long MAX_DECODED_BYTES = 64L * 1024 * 1024;
    public static final long MAX_OBJECT_READ_BYTES = 128L * 1024 * 1024;
    public static final int MAX_RANGE_BYTES = 4 * 1024 * 1024;
    /** Original private retained media envelope; not a public whole-object limit. */
    public static final long MAX_RETAINED_INPUT_BYTES = 64L * 1024 * 1024 - 64 * 1024;
    // Mirror of the Native joined-read admission bound in pangrova-lance/src/modern_blob_ffi.rs. Raising one
    // side without the other admits a cell here that the Worker can only reject after its round trip.
    public static final int MAX_DESCRIPTOR_OBJECTS = 3;

    private NativeLanceBlobCodec() {}

    /** Receipts are selected from the durable accepted closure, never the current object at a path. */
    public static LanceBlobSelection bind(AcceptedSourceSnapshot snapshot, CatalogExecutionBinding catalog,
            BlobFieldAdmission field, int rowOffset, long stableRowId, SourceExactClosureAuthority authority) {
        return bind(snapshot, catalog, field, rowOffset, stableRowId, authority, false);
    }

    /** Private OSS Blob selection uses the same actual accepted member authority, not a write receipt. */
    @org.pangrova.common.api.annotation.Internal
    public static LanceBlobSelection bindQualifiedOssBlob(AcceptedSourceSnapshot snapshot,
            CatalogExecutionBinding catalog, BlobFieldAdmission field, int rowOffset, long stableRowId,
            SourceExactClosureAuthority authority) {
        return bind(snapshot, catalog, field, rowOffset, stableRowId, authority, true);
    }

    private static LanceBlobSelection bind(AcceptedSourceSnapshot snapshot, CatalogExecutionBinding catalog,
            BlobFieldAdmission field, int rowOffset, long stableRowId, SourceExactClosureAuthority authority,
            boolean qualifiedOss) {
        var partition = field.manifest();
        if (!partition.getAcceptedSnapshot().equals(SourceSnapshotCodec.encode(snapshot, catalog))
                || rowOffset < 0 || rowOffset >= partition.getPhysicalRows()) {
            throw new IllegalArgumentException("Media cell differs from the admitted retained partition");
        }
        var requirements = field.requirements().required(snapshot);
        var selected = authority.selectAcceptedExactMembers(snapshot, requirements);
        var closure = selected.closure();
        var scope = new CatalogObjectMembership.Scope(snapshot.exactRevisionScopeSha256(), snapshot.datasetUri());
        var verified = CatalogObjectMembership.verifyExact(
                scope, requirements.iterator(), selected.receipts().iterator());
        var original = partition.getExactReadReceipts();
        if (original.getCompleteDataObjects() != closure.dataObjects()
                || !original.getCompleteMembershipSha256().equals(
                        NativeDatasetReadReceiptCodec.checksum(closure.dataMembershipSha256()))
                || !original.getManifest().equals(NativeDatasetReadReceiptCodec.encodeObject(
                        snapshot.datasetUri(), closure.manifest()))
                || !closure.publication().equals(SourceRetentionIdentity.from(snapshot))
                || !Sha256Digests.equalSha256(verified.digest(scope), selected.selectedMembershipSha256())) {
            throw new IllegalArgumentException("Blob selection differs from original accepted publication");
        }
        var selection = LanceBlobSelection.newBuilder()
                .setAcceptedSnapshot(SourceSnapshotCodec.encode(snapshot, catalog))
                .setSemanticSchemaSha256(field.schema()).setPartitionId(partition.getPartitionId())
                .setPhysicalOffset(rowOffset)
                .setStableRowId(stableRowId).setFieldId(field.fieldId())
                .setManifest(NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), closure.manifest()))
                .setMetadataBudgetBytes(MAX_METADATA_BYTES).setDecodedByteBudget(MAX_DECODED_BYTES)
                .setObjectReadBudgetBytes(MAX_OBJECT_READ_BYTES)
                .setSelectedMembershipSha256(
                        NativeDatasetReadReceiptCodec.checksum(selected.selectedMembershipSha256()))
                .setCompleteDataObjects(closure.dataObjects())
                .setCompleteMembershipSha256(NativeDatasetReadReceiptCodec.checksum(closure.dataMembershipSha256()));
        selected.receipts().forEach(receipt -> selection.addDescriptorObjects(
                NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), receipt)));
        var result = selection.build();
        requireSelection(result, catalog, qualifiedOss);
        return result;
    }

    /** Check the carrier of a joined descriptor. The exact receipt is checked again on allocation. */
    public static boolean isRetainedCopySource(LanceBlobSelection selection, LanceBlobDescriptor descriptor) {
        if (descriptor.hasBaseId()) return false;
        var path = descriptor.getRelativePath();
        return switch (descriptor.getPlacement()) {
            case LANCE_BLOB_PLACEMENT_MANAGED -> path.startsWith("_blobs/");
            case LANCE_BLOB_PLACEMENT_INLINE -> path.startsWith("data/")
                    && selection.getDescriptorObjectsList().stream().anyMatch(r -> r.getRelativePath().equals(path));
            default -> false;
        };
    }

    static boolean isRetainedReferenceSource(LanceBlobSelection selection, LanceBlobDescriptor descriptor) {
        return selection.getAcceptedSnapshot().getDatasetUri().startsWith("s3://")
                && descriptor.getPlacement() == LanceBlobPlacement.LANCE_BLOB_PLACEMENT_MANAGED
                && isRetainedCopySource(selection, descriptor);
    }

    private static void requireInlineCarrier(LanceBlobSelection selection, LanceBlobDescriptor descriptor,
            LanceReadObjectReceipt payload) {
        if (descriptor.getPlacement() == LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE
                && !selection.getDescriptorObjectsList().contains(payload)) {
            throw new IllegalArgumentException("Inline Blob requires the original descriptor DATA receipt");
        }
    }

    /** Freeze the exact accepted same-parent cell and its independently witnessed selected range. */
    public static AcceptedSourceSnapshot requireOriginalInput(OriginalArrowRetainedMediaInput input,
            LanceWriteBinding write) {
        if (!write.hasBaseSnapshot()
                || write.getOperation() != org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND) {
            throw new IllegalArgumentException("Retained Blob requires an original APPEND allocation");
        }
        return requireOriginalInput(input, write.getOriginalInputAllocation(), write.getCatalog(),
                write.getBaseSnapshot());
    }

    private static AcceptedSourceSnapshot requireOriginalInput(OriginalArrowRetainedMediaInput input,
            org.pangrova.protocol.v2.OriginalArrowInputAllocation allocation, CatalogExecutionBinding catalog,
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef parent) {
        if (!input.getUnknownFields().asMap().isEmpty() || !input.hasSelection() || !input.hasOriginalPlan()
                || !input.hasPayload() || !input.hasRangeSha256() || input.getExecutionId().isBlank()
                || !SnapshotPinOwner.forOriginalRetainedMedia(input.getExecutionId()).id()
                        .equals(input.getSourceHoldId()) || input.getDestinationColumn().isBlank()
                || allocation.getMaximumRows() != 1 || !allocation.getWriteColumnNamesList()
                        .contains(input.getDestinationColumn())
                || !parent.equals(input.getSelection().getAcceptedSnapshot())) {
            throw new IllegalArgumentException("Retained Blob requires an original singleton APPEND allocation");
        }
        // Only an already issued exact same-parent original APPEND may use the private OSS selection.
        var snapshot = requireSelection(input.getSelection(), catalog, parent.getDatasetUri().startsWith("oss://"));
        requirePlan(input.getSelection(), input.getOriginalPlan());
        var descriptor = input.getOriginalPlan().getBlobDescriptor();
        if (input.getOriginalPlan().getIsNull()
                || !input.getDestinationColumn().equals(input.getOriginalPlan().getFieldName())
                || !input.getDestinationColumn().equals(input.getSelection().getFieldName())
                || !isRetainedCopySource(input.getSelection(), descriptor)
                || (input.getExternalReference() && !isRetainedReferenceSource(input.getSelection(), descriptor))
                || input.getRangeOffset() < 0 || input.getRangeLength() <= 0
                || input.getRangeLength() > MAX_RETAINED_INPUT_BYTES
                || input.getRangeOffset() > descriptor.getLength()
                || input.getRangeLength() > descriptor.getLength() - input.getRangeOffset()) {
            throw new IllegalArgumentException("Retained Blob input is outside its original managed range");
        }
        requirePayload(snapshot, descriptor, input.getPayload());
        requireInlineCarrier(input.getSelection(), descriptor, input.getPayload());
        NativeDatasetReadReceiptCodec.digest(input.getRangeSha256());
        return snapshot;
    }

    /** Reconcile the selected source against the already sealed original V289 parent; no new storage lookup. */
    public static void requireOriginalInputParent(OriginalArrowRetainedMediaInput input,
            LanceWriteBinding write, LanceBlobAppendParent parent) {
        var accepted = requireOriginalInput(input, write);
        requireOriginalParentMembership(input, write.getCatalog(), accepted, parent);
    }

    /** Reopen the same selected evidence from a canonical, already-issued stage request. */
    public static void requireOriginalStageInput(org.pangrova.protocol.v2.LanceBlobStageInputRequest original,
            CatalogExecutionBinding catalog, String executionId, LanceBlobAppendParent parent) {
        var allocation = original.getAllocation();
        var input = allocation.getRetainedMedia();
        var accepted = requireOriginalInput(input, allocation, catalog, parent.wire().getSnapshot());
        if (!executionId.equals(input.getExecutionId()) || original.getRows() != 1
                || original.getWinnersCount() != 1
                || original.getInputObjectBytes() < 0 || original.getStageBytes() <= original.getInputObjectBytes()
                || input.getRangeLength() > original.getStageBytes() - original.getInputObjectBytes()) {
            throw new IllegalArgumentException("Retained Blob differs from its original stage bounds");
        }
        requireOriginalParentMembership(input, catalog, accepted, parent);
    }

    static void requireExternalCandidate(OriginalArrowRetainedMediaInput input, CatalogExecutionBinding catalog,
            LanceBlobAppendParent parent) {
        var selected = input.getSelection();
        var snapshot = requireSelection(selected, catalog);
        requirePlan(selected, input.getOriginalPlan());
        var descriptor = input.getOriginalPlan().getBlobDescriptor();
        if (!input.getExternalReference() || !isRetainedReferenceSource(selected, descriptor)
                || !SnapshotPinOwner.forOriginalRetainedMedia(input.getExecutionId()).id()
                        .equals(input.getSourceHoldId())
                || !selected.getFieldName().equals(input.getDestinationColumn())
                || input.getRangeOffset() < 0 || input.getRangeOffset() > descriptor.getLength()
                || input.getRangeLength() > descriptor.getLength() - input.getRangeOffset()) {
            throw new IllegalArgumentException("External Blob candidate differs from its selected range");
        }
        requirePayload(snapshot, descriptor, input.getPayload());
        requireOriginalParentMembership(input, catalog, snapshot, parent);
    }

    private static void requireOriginalParentMembership(OriginalArrowRetainedMediaInput input,
            CatalogExecutionBinding catalog, AcceptedSourceSnapshot accepted, LanceBlobAppendParent parent) {
        var known = parent.wire().getReceipts();
        var selected = input.getSelection();
        if (!parent.wire().getSnapshot().equals(SourceSnapshotCodec.encode(accepted, catalog))
                || selected.getFieldId() != parent.wire().getBlobFieldId()
                || !java.security.MessageDigest.isEqual(selected.getSemanticSchemaSha256().getDigest().toByteArray(),
                        parent.wire().getSemanticSchemaSha256().toByteArray())
                || !selected.getManifest().equals(known.getManifest())
                || selected.getCompleteDataObjects() != known.getCompleteDataObjects()
                || !selected.getCompleteMembershipSha256().equals(known.getCompleteMembershipSha256())
                || !known.getObjectsList().containsAll(selected.getDescriptorObjectsList())
                || !known.getObjectsList().contains(input.getPayload())) {
            throw new IllegalArgumentException("Original media selection differs from its retained V289 parent");
        }
    }

    /** The semantic schema is a separate admitted expectation; it never substitutes for physical identity. */
    public static AcceptedSourceSnapshot requireSelection(LanceBlobSelection selection,
            CatalogExecutionBinding catalog) {
        return requireSelection(selection, catalog, false);
    }

    /** The retained OSS source branch is never admitted through the ordinary S3 method. */
    @org.pangrova.common.api.annotation.Internal
    public static AcceptedSourceSnapshot requireQualifiedOssSelection(LanceBlobSelection selection,
            CatalogExecutionBinding catalog) {
        return requireSelection(selection, catalog, true);
    }

    private static AcceptedSourceSnapshot requireSelection(LanceBlobSelection selection,
            CatalogExecutionBinding catalog, boolean qualifiedOss) {
        LanceBlobExtentProfile.requireLegacyBlobSelection(selection);
        if (selection.getDescriptorObjectsCount() == 0
                || selection.getDescriptorObjectsCount() > MAX_DESCRIPTOR_OBJECTS
                || selection.getCompleteDataObjects() < selection.getDescriptorObjectsCount()) {
            throw new IllegalArgumentException("Blob cell differs from the bounded Native descriptor closure");
        }
        if (!selection.getUnknownFields().asMap().isEmpty() || !selection.hasAcceptedSnapshot()
                || !selection.hasManifest() || selection.getPartitionId() < 0
                || selection.getPartitionId() >= NativeDatasetReadReceiptPort.PARTITION_ID_LIMIT
                || selection.getPhysicalOffset() < 0
                || selection.getPhysicalOffset() >= NativeDatasetReadReceiptPort.MAX_PARTITION_ROWS
                || selection.getFieldId() < 0
                || selection.getMetadataBudgetBytes() <= 0 || selection.getMetadataBudgetBytes() > MAX_METADATA_BYTES
                || selection.getDecodedByteBudget() <= 0 || selection.getDecodedByteBudget() > MAX_DECODED_BYTES
                || selection.getObjectReadBudgetBytes() <= 0
                || selection.getObjectReadBudgetBytes() > MAX_OBJECT_READ_BYTES) {
            throw new IllegalArgumentException("Blob selection requires a bounded exact retained cell");
        }
        NativeDatasetReadReceiptCodec.digest(selection.getSemanticSchemaSha256());
        var snapshot = SourceSnapshotCodec.decode(selection.getAcceptedSnapshot(), catalog);
        if (snapshot.exactRevisionScopeSha256().isEmpty()
                || snapshot.manifestSize() > selection.getMetadataBudgetBytes()
                || !snapshot.datasetUri().startsWith(qualifiedOss ? "oss://" : "s3://")) {
            throw new IllegalArgumentException("Blob selection requires the root-local exact provider cohort");
        }
        NativeDatasetReadReceiptCodec.decodeSelection(LancePartitionReadReceipts.newBuilder()
                .setManifest(selection.getManifest()).addAllObjects(selection.getDescriptorObjectsList())
                .setSelectedMembershipSha256(selection.getSelectedMembershipSha256())
                .setCompleteDataObjects(selection.getCompleteDataObjects())
                .setCompleteMembershipSha256(selection.getCompleteMembershipSha256()).build(),
                snapshot, Optional.empty());
        return snapshot;
    }

    /** Recheck the exact plan execution request. */
    public static AcceptedSourceSnapshot requireRequest(LanceBlobPlanRequest request) {
        return requireRequest(request, false);
    }

    /** Private original OSS plan; the Worker independently confirms its read-only lease. */
    @org.pangrova.common.api.annotation.Internal
    public static AcceptedSourceSnapshot requireQualifiedOssRequest(LanceBlobPlanRequest request) {
        return requireRequest(request, true);
    }

    private static AcceptedSourceSnapshot requireRequest(LanceBlobPlanRequest request, boolean qualifiedOss) {
        var snapshot = requireSelection(request.getSelection(), request.getCatalog(), qualifiedOss);
        if (qualifiedOss != request.hasOriginalOssBlobTarget()) {
            throw new IllegalArgumentException("Original qualified OSS Blob requires its actual Worker target");
        }
        if (qualifiedOss) requireOssTarget(request.getOriginalOssBlobTarget());
        requireRequestIdentity(request.getUnknownFields().asMap().isEmpty(), snapshot,
                request.getSecurity().getTenantId(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs());
        return snapshot;
    }

    /** Recheck the exact range request and original joined plan. */
    public static AcceptedSourceSnapshot requireRequest(LanceBlobReadRequest request) {
        return requireRequest(request, false);
    }

    /** Private original OSS range; original joined plan and exact payload are still required. */
    @org.pangrova.common.api.annotation.Internal
    public static AcceptedSourceSnapshot requireQualifiedOssRequest(LanceBlobReadRequest request) {
        return requireRequest(request, true);
    }

    private static AcceptedSourceSnapshot requireRequest(LanceBlobReadRequest request, boolean qualifiedOss) {
        var snapshot = requireSelection(request.getSelection(), request.getCatalog(), qualifiedOss);
        if (qualifiedOss != request.hasOriginalOssBlobTarget()) {
            throw new IllegalArgumentException("Original qualified OSS Blob requires its actual Worker target");
        }
        if (qualifiedOss) requireOssTarget(request.getOriginalOssBlobTarget());
        requireRequestIdentity(request.getUnknownFields().asMap().isEmpty(), snapshot,
                request.getSecurity().getTenantId(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs());
        requirePlan(request.getSelection(), request.getOriginalPlan());
        if (request.getOriginalPlan().getIsNull() || !request.hasPayload()) {
            throw new IllegalArgumentException("Blob range requires a nonnull independently planned cell");
        }
        var descriptor = request.getOriginalPlan().getBlobDescriptor();
        requirePayload(snapshot, descriptor, request.getPayload());
        requireInlineCarrier(request.getSelection(), descriptor, request.getPayload());
        requireRange(request.getOriginalPlan().getBlobDescriptor().getLength(),
                request.getRangeOffset(), request.getRangeLength());
        return snapshot;
    }

    /** The existing authenticated Worker registration is required by the original private OSS read. */
    @org.pangrova.common.api.annotation.Internal
    public static void requireOssTarget(LanceOssBlobReadTarget target) {
        if (!target.getUnknownFields().asMap().isEmpty() || target.getWorkerId().isBlank()
                || target.getWorkerId().length() > 1024 || !target.hasWorker()) {
            throw new IllegalArgumentException("Original OSS Blob worker registration is incomplete");
        }
        org.pangrova.protocol.execution.identity.WorkerExecutionIdentity.from(target.getWorker());
    }

    private static void requireRequestIdentity(boolean canonical, AcceptedSourceSnapshot snapshot, String tenant,
            String executionId, org.pangrova.protocol.v2.ExecutionOwnerIdentity owner, long epoch, long deadline) {
        if (!canonical || !snapshot.tenant().equals(tenant) || executionId.isBlank() || epoch <= 0 || deadline <= 0
                || owner.getOwnerId().isBlank() || owner.getOwnerIncarnation().isBlank()
                || owner.getFencingToken() <= 0) {
            throw new IllegalArgumentException("Blob RPC requires current original execution ownership");
        }
    }

    /** Validate the exact selection echo and joined descriptor. */
    public static void requirePlan(LanceBlobSelection selection, LanceBlobPlanResult plan) {
        if (!plan.getUnknownFields().asMap().isEmpty() || !plan.getSdkJoined()
                || !ProtocolChecksums.sha256(selection.toByteArray()).equals(plan.getSelectionSha256())
                || plan.getIsNull() == plan.hasBlobDescriptor()
                || (!selection.getFieldName().isEmpty() && !selection.getFieldName().equals(plan.getFieldName()))) {
            throw new IllegalArgumentException("Blob plan differs from its original joined selection");
        }
        if (!plan.getIsNull()) requireDescriptor(selection, plan.getBlobDescriptor());
    }

    private static void requireDescriptor(LanceBlobSelection selection, LanceBlobDescriptor descriptor) {
        boolean external = descriptor.getPlacement() == LanceBlobPlacement.LANCE_BLOB_PLACEMENT_EXTERNAL;
        if (external != descriptor.hasRetainedReceiptSha256()) {
            throw new IllegalArgumentException("Only an External Blob binds a retained receipt");
        }
        if (external) {
            NativeDatasetReadReceiptCodec.digest(descriptor.getRetainedReceiptSha256());
            if (!selection.getAcceptedSnapshot().getDatasetUri().startsWith("s3://")
                    || !descriptor.getRelativePath().startsWith("_blobs/") || descriptor.getLength() <= 0
                    || descriptor.hasExpectedObjectBytes()) {
                throw new IllegalArgumentException("External Blob requires an original Managed S3 carrier");
            }
        }
        if (!descriptor.getUnknownFields().asMap().isEmpty()
                || descriptor.getPlacement() == LanceBlobPlacement.LANCE_BLOB_PLACEMENT_UNSPECIFIED
                || descriptor.getPlacement() == LanceBlobPlacement.UNRECOGNIZED
                || descriptor.getPlacement() == LanceBlobPlacement.LANCE_BLOB_PLACEMENT_MANAGED_WITH_BASE
                || descriptor.hasBaseId() || descriptor.getObjectOffset() < 0 || descriptor.getLength() < 0
                || descriptor.getLength() > Long.MAX_VALUE - descriptor.getObjectOffset()) {
            throw new IllegalArgumentException("Blob descriptor is outside the root-local qualified placement");
        }
        AcceptedSourceSnapshot.requireRelativePath(descriptor.getRelativePath());
        if (descriptor.hasExpectedObjectBytes() && (descriptor.getExpectedObjectBytes() < 0
                || descriptor.getObjectOffset() + descriptor.getLength() > descriptor.getExpectedObjectBytes())) {
            throw new IllegalArgumentException("Blob descriptor exceeds its declared carrier extent");
        }
    }

    /** Adopts no new storage object: resolve the exact planned payload against the original sealed membership. */
    public static LanceReadObjectReceipt hydratePayload(AcceptedSourceSnapshot snapshot, LanceBlobSelection selection,
            LanceBlobPlanResult plan, SourceExactClosureAuthority authority) {
        requirePlan(selection, plan);
        if (plan.getIsNull() || !SourceSnapshotCodec.encode(snapshot, selection.getAcceptedSnapshot().getCatalog())
                .equals(selection.getAcceptedSnapshot())) {
            throw new IllegalArgumentException("Blob payload differs from its original snapshot");
        }
        var descriptor = plan.getBlobDescriptor();
        var required = List.of(new CatalogObjectMembership.Required(snapshot.datasetUri() + "/"
                + descriptor.getRelativePath(),
                descriptor.hasExpectedObjectBytes() ? descriptor.getExpectedObjectBytes() : -1));
        var selected = authority.selectAcceptedExactMembers(snapshot, required);
        var scope = new CatalogObjectMembership.Scope(snapshot.exactRevisionScopeSha256(), snapshot.datasetUri());
        var verified = CatalogObjectMembership.verifyExact(scope, required.iterator(), selected.receipts().iterator());
        var closure = selected.closure();
        if (!closure.publication().equals(SourceRetentionIdentity.from(snapshot))
                || closure.dataObjects() != selection.getCompleteDataObjects()
                || !NativeDatasetReadReceiptCodec.checksum(closure.dataMembershipSha256())
                        .equals(selection.getCompleteMembershipSha256())
                || !NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), closure.manifest())
                        .equals(selection.getManifest())
                || !Sha256Digests.equalSha256(verified.digest(scope), selected.selectedMembershipSha256())
                || selected.receipts().size() != 1) {
            throw new IllegalArgumentException("Blob payload requires the same durable complete seal");
        }
        var payload = NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), selected.receipts().get(0));
        requirePayload(snapshot, descriptor, payload);
        requireInlineCarrier(selection, descriptor, payload);
        return payload;
    }

    static void requirePayload(AcceptedSourceSnapshot snapshot, LanceBlobDescriptor descriptor,
            LanceReadObjectReceipt payload) {
        var receipt = NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), payload);
        var member = receipt.toMembershipReceipt(new CatalogObjectMembership.Scope(
                snapshot.exactRevisionScopeSha256(), snapshot.datasetUri()));
        if (descriptor.getPlacement() == LanceBlobPlacement.LANCE_BLOB_PLACEMENT_EXTERNAL
                && (!snapshot.datasetUri().startsWith("s3://")
                || !ProtocolChecksums.sha256(payload.toByteArray()).equals(descriptor.getRetainedReceiptSha256()))) {
            throw new IllegalArgumentException("External Blob differs from the original immutable receipt");
        }
        if (!descriptor.getRelativePath().equals(payload.getRelativePath())
                || (descriptor.hasExpectedObjectBytes() && descriptor.getExpectedObjectBytes() != member.bytes())
                || descriptor.getObjectOffset() + descriptor.getLength() > member.bytes()) {
            throw new IllegalArgumentException("Blob payload differs from the exact planned carrier");
        }
    }

    private static void requireRange(long size, long offset, int count) {
        if (offset < 0 || offset > size || count < 0 || count > MAX_RANGE_BYTES
                || count > size - offset || (count == 0 && offset != size)) {
            throw new IllegalArgumentException("Blob read requires an exact bounded range or explicit EOF");
        }
    }

    /** Validate that the joined result exactly fulfills a bounded range or EOF. */
    public static void requireResult(LanceBlobReadRequest request, LanceBlobReadResult result) {
        requireResult(request, result, false);
    }

    /** Validate the actual joined exact OSS Blob bytes under the original read-only lease. */
    @org.pangrova.common.api.annotation.Internal
    public static void requireQualifiedOssResult(LanceBlobReadRequest request, LanceBlobReadResult result) {
        requireResult(request, result, true);
    }

    private static void requireResult(LanceBlobReadRequest request, LanceBlobReadResult result,
            boolean qualifiedOss) {
        requireRequest(request, qualifiedOss);
        long size = request.getOriginalPlan().getBlobDescriptor().getLength();
        if (!result.getUnknownFields().asMap().isEmpty() || !result.getSdkJoined()
                || !ProtocolChecksums.sha256(request.getSelection().toByteArray()).equals(result.getSelectionSha256())
                || !ProtocolChecksums.sha256(request.getOriginalPlan().toByteArray()).equals(result.getPlanSha256())
                || result.getRangeOffset() != request.getRangeOffset()
                || result.getData().size() != request.getRangeLength()
                || result.getBlobSize() != size
                || result.getEof() != (request.getRangeOffset() + request.getRangeLength() == size)) {
            throw new IllegalArgumentException("Blob bytes differ from the exact joined requested range");
        }
    }
}
