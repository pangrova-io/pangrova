package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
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
import org.pangrova.protocol.v2.LancePartitionReadReceipts;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;

import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.BlobFieldAdmission;

import java.util.List;
import java.util.Optional;

/** Exact retained media-cell requests; only the original authority hydrates physical object revisions. */
public final class NativeLanceBlobCodec {
    public static final long MAX_METADATA_BYTES = 8L * 1024 * 1024;
    public static final long MAX_DECODED_BYTES = 64L * 1024 * 1024;
    public static final long MAX_OBJECT_READ_BYTES = 128L * 1024 * 1024;
    public static final int MAX_RANGE_BYTES = 4 * 1024 * 1024;
    // Mirror of the Native joined-read admission bound in lance-ffi/src/modern_blob_ffi.rs. Raising one
    // side without the other admits a cell here that the Worker can only reject after its round trip.
    public static final int MAX_DESCRIPTOR_OBJECTS = 3;

    private NativeLanceBlobCodec() {}

    /** Receipts are selected from the durable accepted closure, never the current object at a path. */
    public static LanceBlobSelection bind(AcceptedSourceSnapshot snapshot, CatalogExecutionBinding catalog,
            BlobFieldAdmission field, int rowOffset, long stableRowId, SourceExactClosureAuthority authority) {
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
        requireSelection(result, catalog);
        return result;
    }

    /** The semantic schema is a separate admitted expectation; it never substitutes for physical identity. */
    public static AcceptedSourceSnapshot requireSelection(LanceBlobSelection selection,
            CatalogExecutionBinding catalog) {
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
                || !snapshot.datasetUri().startsWith("s3://")) {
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
        var snapshot = requireSelection(request.getSelection(), request.getCatalog());
        requireRequestIdentity(request.getUnknownFields().asMap().isEmpty(), snapshot,
                request.getSecurity().getTenantId(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs());
        return snapshot;
    }

    /** Recheck the exact range request and original joined plan. */
    public static AcceptedSourceSnapshot requireRequest(LanceBlobReadRequest request) {
        var snapshot = requireSelection(request.getSelection(), request.getCatalog());
        requireRequestIdentity(request.getUnknownFields().asMap().isEmpty(), snapshot,
                request.getSecurity().getTenantId(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs());
        requirePlan(request.getSelection(), request.getOriginalPlan());
        if (request.getOriginalPlan().getIsNull() || !request.hasPayload()) {
            throw new IllegalArgumentException("Blob range requires a nonnull independently planned cell");
        }
        requirePayload(snapshot, request.getOriginalPlan().getBlobDescriptor(), request.getPayload());
        requireRange(request.getOriginalPlan().getBlobDescriptor().getLength(),
                request.getRangeOffset(), request.getRangeLength());
        return snapshot;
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
                || plan.getIsNull() == plan.hasBlobDescriptor()) {
            throw new IllegalArgumentException("Blob plan differs from its original joined selection");
        }
        if (!plan.getIsNull()) requireDescriptor(plan.getBlobDescriptor());
    }

    private static void requireDescriptor(LanceBlobDescriptor descriptor) {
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
        return payload;
    }

    private static void requirePayload(AcceptedSourceSnapshot snapshot, LanceBlobDescriptor descriptor,
            LanceReadObjectReceipt payload) {
        var receipt = NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), payload);
        var member = receipt.toMembershipReceipt(new CatalogObjectMembership.Scope(
                snapshot.exactRevisionScopeSha256(), snapshot.datasetUri()));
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
        requireRequest(request);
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
