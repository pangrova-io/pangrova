package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceBlobDescriptor;
import org.pangrova.protocol.v2.LanceBlobExtentManifestPlan;
import org.pangrova.protocol.v2.LanceBlobExtentManifestResult;
import org.pangrova.protocol.v2.LanceBlobExtentPackReference;
import org.pangrova.protocol.v2.LanceBlobExtentProofRequest;
import org.pangrova.protocol.v2.LanceBlobExtentProofResult;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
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
    private static final int MAX_EXTENT_ANCESTORS = 128;
    private static final int MAX_EXTENT_PAGE_BYTES = 64 * 1024;
    private static final int MAX_EXTENT_PACK_BYTES = 1024 * 1024;

    private NativeLanceBlobCodec() {}

    /** Canonical original accepted root, with an exact pack receipt only for pack/proof mode. */
    public static LanceBlobExtentPackReference extentPackReference(
            SourceExactClosureAuthority.ExtentReadSnapshot held, CatalogExecutionBinding catalog, boolean includePack) {
        return extentPackReference(held.snapshot().reference(), held.closure(), catalog, includePack);
    }

    /** Encode an already authorized ancestor with the original request catalog. */
    public static LanceBlobExtentPackReference extentAncestorReference(SourceExactClosureAuthority.ExtentAncestor held,
            SourceExactClosureAuthority.ExtentAncestorRequest request) {
        var encoded = extentPackReference(held.reference(), held.closure(), request.catalog(), true);
        if (held.reference().version() != request.version()
                || !Sha256Digests.equalSha256(request.receiptSha256(),
                        Sha256Digests.sha256Hex(encoded.getPack().toByteArray()))) {
            throw new IllegalArgumentException("Original ancestor differs from its authenticated prior link");
        }
        return encoded;
    }

    /** Original exact encoded receipt digest used by catalog range validation. */
    public static String extentPackReceiptSha256(AcceptedSourceSnapshot reference,
            AcceptedSourceClosure.ExtentPack pack) {
        return Sha256Digests.sha256Hex(NativeDatasetReadReceiptCodec.encodeObject(reference.datasetUri(), pack.pack())
                .toByteArray());
    }

    private static LanceBlobExtentPackReference extentPackReference(AcceptedSourceSnapshot snapshot,
            AcceptedSourceClosure closure, CatalogExecutionBinding catalog, boolean includePack) {
        var extent = closure.extentPack();
        var value = LanceBlobExtentPackReference.newBuilder()
                .setSnapshot(SourceSnapshotCodec.encodeExtent(snapshot, catalog)).setRoot(extent.root());
        if (includePack) {
            value.setPack(NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), extent.pack()));
        }
        return value.build();
    }

    /** Exact original immutable manifest receipt from its existing typed held source. */
    public static LanceReadObjectReceipt extentManifestReceipt(SourceExactClosureAuthority.ExtentReadSnapshot held) {
        return NativeDatasetReadReceiptCodec.encodeObject(held.snapshot().reference().datasetUri(),
                held.closure().manifest());
    }

    /** Typed descriptor selection binds only the already resolved original member subset and logical field. */
    public static LanceBlobSelection bindExtent(SourceExactClosureAuthority.ExtentReadSnapshot held,
            CatalogExecutionBinding catalog, long partitionId, int offset, long stableRowId, String fieldName,
            SourceExactClosureAuthority.ExtentSelectedMembers selected, long metadataBudget, long decodedBudget,
            long objectReadBudget, ByteString acceptanceSha256) {
        var snapshot = held.snapshot().reference();
        var accepted = SourceSnapshotCodec.encodeExtent(snapshot, catalog);
        var selectedHeld = selected.held();
        if (fieldName == null || fieldName.isBlank() || fieldName.length() > 1024
                || !accepted.equals(SourceSnapshotCodec.encodeExtent(selectedHeld.snapshot().reference(), catalog))
                || !held.closure().equals(selectedHeld.closure())
                || !held.semanticSchemaSha256().equals(selectedHeld.semanticSchemaSha256())) {
            throw new IllegalArgumentException("Typed Blob descriptor differs from its original selected held source");
        }
        var root = held.closure().extentPack().root();
        var value = LanceBlobSelection.newBuilder().setClosureProfileValue(2).setAcceptedSnapshot(accepted)
                .setExtentRoleSha256(acceptanceSha256)
                .setExtentRoot(root)
                .setExtentPack(NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(),
                        held.closure().extentPack().pack()))
                .setManifest(extentManifestReceipt(held)).setFieldId(root.getBlobFieldId()).setFieldName(fieldName)
                .setSemanticSchemaSha256(NativeDatasetReadReceiptCodec.checksum(
                        HexFormat.of().formatHex(held.semanticSchemaSha256().toByteArray())))
                .setPartitionId(partitionId).setPhysicalOffset(offset).setStableRowId(stableRowId)
                .setMetadataBudgetBytes(metadataBudget).setDecodedByteBudget(decodedBudget)
                .setObjectReadBudgetBytes(objectReadBudget).addAllDescriptorObjects(selected.receipts())
                .addAllMemberProofs(selected.proofs()).setSelectedMembershipSha256(
                        NativeDatasetReadReceiptCodec.checksum(selected.selectedMembershipSha256())).build();
        requireExtentSelection(value, catalog, snapshot.datasetUri().startsWith("oss://"));
        return value;
    }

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
        requireOriginalMediaIdentity(input, parent);
        if (allocation.getMaximumRows() != 1 || allocation.hasRetainedFile()
                || !allocation.getWriteColumnNamesList().contains(input.getDestinationColumn())) {
            throw new IllegalArgumentException("Retained Blob requires an original singleton APPEND allocation");
        }
        if (parent.getClosureProfileValue() == 2) {
            return requireOriginalExtentMedia(input, catalog, parent);
        }
        if (input.hasPayloadMemberProof()) {
            throw new IllegalArgumentException("Legacy retained Blob cannot carry a typed payload proof");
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

    private static void requireOriginalMediaIdentity(OriginalArrowRetainedMediaInput input,
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef parent) {
        if (!input.getUnknownFields().asMap().isEmpty() || !input.hasSelection() || !input.hasOriginalPlan()
                || !input.hasPayload() || !input.hasRangeSha256() || input.getExecutionId().isBlank()
                || !SnapshotPinOwner.forOriginalRetainedMedia(input.getExecutionId()).id()
                        .equals(input.getSourceHoldId()) || input.getDestinationColumn().isBlank()
                || !parent.equals(input.getSelection().getAcceptedSnapshot())) {
            throw new IllegalArgumentException("Retained Blob requires its original same-parent held cell");
        }
    }

    /** Existing same-parent exact copies and original S3 managed references, never OSS external references. */
    private static AcceptedSourceSnapshot requireOriginalExtentMedia(OriginalArrowRetainedMediaInput input,
            CatalogExecutionBinding catalog, org.pangrova.protocol.v2.AcceptedSourceSnapshotRef parent) {
        requireOriginalMediaIdentity(input, parent);
        var selected = input.getSelection();
        boolean oss = parent.getDatasetUri().startsWith("oss://");
        if (parent.getClosureProfileValue() != 2 || (oss && input.getExternalReference())) {
            throw new IllegalArgumentException("Typed retained media requires its exact original provider mode");
        }
        var snapshot = requireExtentSelection(selected, catalog, oss);
        requirePlan(selected, input.getOriginalPlan());
        var descriptor = input.getOriginalPlan().getBlobDescriptor();
        if (input.getOriginalPlan().getIsNull()
                || !isRetainedCopySource(selected, descriptor)
                || (input.getExternalReference() && !isRetainedReferenceSource(selected, descriptor))
                || !input.getDestinationColumn().equals(input.getOriginalPlan().getFieldName())
                || !input.getDestinationColumn().equals(selected.getFieldName())
                || input.getRangeOffset() < 0 || input.getRangeLength() <= 0
                || input.getRangeLength() > MAX_RETAINED_INPUT_BYTES
                || input.getRangeOffset() > descriptor.getLength()
                || input.getRangeLength() > descriptor.getLength() - input.getRangeOffset()) {
            throw new IllegalArgumentException("Typed retained media differs from its exact original managed range");
        }
        var proof = originalExtentMediaProof(input, descriptor);
        requireExtentPayload(snapshot, selected, descriptor, input.getPayload(), proof);
        NativeDatasetReadReceiptCodec.digest(input.getRangeSha256());
        return snapshot;
    }

    private static LanceBlobMemberProof originalExtentMediaProof(OriginalArrowRetainedMediaInput input,
            LanceBlobDescriptor descriptor) {
        if (descriptor.getPlacement() == LanceBlobPlacement.LANCE_BLOB_PLACEMENT_MANAGED) {
            if (!input.hasPayloadMemberProof() || input.getPayloadMemberProof().getRole() != 4) {
                throw new IllegalArgumentException("Managed retained media requires its detached MEDIA proof");
            }
            return input.getPayloadMemberProof();
        }
        if (descriptor.getPlacement() == LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE
                && !input.hasPayloadMemberProof()) {
            var selection = input.getSelection();
            for (int i = 0; i < selection.getDescriptorObjectsCount(); i++) {
                if (selection.getDescriptorObjects(i).equals(input.getPayload())) {
                    return selection.getMemberProofs(i);
                }
            }
        }
        throw new IllegalArgumentException("Inline retained media requires only its original DATA carrier proof");
    }

    private static void requireOriginalExtentMediaMembership(OriginalArrowRetainedMediaInput input,
            org.pangrova.protocol.v2.LanceBlobAppendBase parent) {
        var selection = input.getSelection();
        if (parent.getClosureProfileValue() != 2 || !parent.getSnapshot().equals(selection.getAcceptedSnapshot())
                || selection.getFieldId() != parent.getBlobFieldId()
                || !selection.getSemanticSchemaSha256().getDigest().equals(parent.getSemanticSchemaSha256())
                || !selection.getManifest().equals(parent.getReceipts().getManifest())
                || !selection.getExtentRoot().equals(parent.getExtentRoot())
                || !selection.getExtentPack().equals(parent.getExtentPack())) {
            throw new IllegalArgumentException("Typed retained media differs from its original exact parent pack");
        }
    }

    /** Recheck the exact already accepted P2 parent using the original frozen allocation. */
    public static void requireOriginalExtentInputParent(OriginalArrowRetainedMediaInput input,
            LanceWriteBinding write, LanceBlobExtentSuccessorParent parent) {
        requireOriginalInput(input, write);
        requireOriginalExtentMediaMembership(input, parent.wire());
    }

    /** Original single elected input and its unchanged exact parent; no new read authority. */
    public static void requireOriginalExtentStageInput(org.pangrova.protocol.v2.LanceBlobStageInputRequest original,
            CatalogExecutionBinding catalog, String executionId, org.pangrova.protocol.v2.LanceBlobAppendBase parent) {
        var input = original.getAllocation().getRetainedMedia();
        requireOriginalInput(input, original.getAllocation(), catalog, parent.getSnapshot());
        requireOriginalExtentMediaMembership(input, parent);
        requireOriginalExtentMediaStageBounds(original, executionId, input);
    }

    private static void requireOriginalExtentMediaStageBounds(
            org.pangrova.protocol.v2.LanceBlobStageInputRequest original, String executionId,
            OriginalArrowRetainedMediaInput input) {
        if (!executionId.equals(input.getExecutionId()) || original.getRows() != 1
                || original.getWinnersCount() != 1 || original.getInputObjectBytes() <= 0
                || original.getWinners(0).getRowsWritten() != 1
                || original.getWinners(0).getInputBytes() != original.getInputObjectBytes()
                || original.getInputObjectBytes() > original.getStageBytes()
                || input.getRangeLength() > original.getStageBytes() - original.getInputObjectBytes()) {
            throw new IllegalArgumentException("Typed retained media differs from its original singleton stage bounds");
        }
    }

    /** Independently reopen the candidate's original held media and exact P2 membership. */
    static void requireOriginalExtentMediaCandidate(OriginalArrowRetainedMediaInput input,
            CatalogExecutionBinding catalog, String executionId, org.pangrova.protocol.v2.LanceBlobAppendBase parent) {
        if (!executionId.equals(input.getExecutionId())) {
            throw new IllegalArgumentException("Typed retained media differs from its original execution");
        }
        requireOriginalExtentMedia(input, catalog, parent.getSnapshot());
        requireOriginalExtentMediaMembership(input, parent);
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
        if (input.hasPayloadMemberProof() || !input.getExternalReference()
                || !isRetainedReferenceSource(selected, descriptor)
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
        requireCellBounds(selection);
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

    private static void requireCellBounds(LanceBlobSelection selection) {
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
    }

    /** Exact structural P2 cell; this does not install a source pin, provider lease, or signed Worker role. */
    public static AcceptedSourceSnapshot requireExtentSelection(LanceBlobSelection selection,
            CatalogExecutionBinding catalog, boolean qualifiedOss) {
        requireCellBounds(selection);
        if (selection.getClosureProfileValue() != 2 || selection.getExtentRoleSha256().size() != 32
                || !selection.hasExtentRoot() || !selection.hasExtentPack()
                || selection.getDescriptorObjectsCount() == 0
                || selection.getDescriptorObjectsCount() > MAX_DESCRIPTOR_OBJECTS
                || selection.getMemberProofsCount() != selection.getDescriptorObjectsCount()
                || selection.getCompleteDataObjects() != 0 || selection.hasCompleteMembershipSha256()) {
            throw new IllegalArgumentException("Original typed Blob selection cannot carry a flat closure");
        }
        var snapshot = SourceSnapshotCodec.decodeExtent(selection.getAcceptedSnapshot(), catalog);
        var root = selection.getExtentRoot();
        if (!snapshot.datasetUri().startsWith(qualifiedOss ? "oss://" : "s3://")
                || selection.getStableRowId() < 0 || selection.getStableRowId() >= root.getRows()
                || selection.getFieldId() != root.getBlobFieldId()
                || snapshot.manifestSize() > selection.getMetadataBudgetBytes()
                || root.getPackBytes() > selection.getMetadataBudgetBytes() - snapshot.manifestSize()) {
            throw new IllegalArgumentException("Original typed Blob cell differs from its root and provider scope");
        }
        var manifest = NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), selection.getManifest());
        var pack = NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), selection.getExtentPack());
        AcceptedSourceClosure.extentPack(snapshot, manifest, root, pack);
        if (!NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), manifest).equals(selection.getManifest())
                || !NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), pack)
                        .equals(selection.getExtentPack())) {
            throw new IllegalArgumentException("Original typed manifest or pack receipt is not canonical");
        }
        var exact = new ArrayList<CatalogObjectMembership.ExactReceipt>(selection.getDescriptorObjectsCount());
        String previous = "";
        for (int i = 0; i < selection.getDescriptorObjectsCount(); i++) {
            var proof = selection.getMemberProofs(i);
            var wire = selection.getDescriptorObjects(i);
            var receipt = NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), wire);
            if (proof.getRelativePath().compareTo(previous) <= 0 || proof.getRole() != 3
                    || !LanceBlobMemberProofVerifier.requireExact(snapshot, root, proof, receipt).equals(wire)) {
                throw new IllegalArgumentException("Typed descriptor lacks its exact ordered DATA proof");
            }
            previous = proof.getRelativePath();
            exact.add(receipt);
        }
        var scope = new CatalogObjectMembership.Scope(snapshot.exactRevisionScopeSha256(), snapshot.datasetUri());
        var verified = CatalogObjectMembership.verifyExact(scope,
                exact.stream().map(receipt -> new CatalogObjectMembership.Required(
                        receipt.uri(), receipt.revision().sizeBytes())).iterator(), exact.iterator());
        if (!Sha256Digests.equalSha256(verified.digest(scope),
                NativeDatasetReadReceiptCodec.digest(selection.getSelectedMembershipSha256()))) {
            throw new IllegalArgumentException("Typed Blob descriptor subset digest differs from its exact receipts");
        }
        return snapshot;
    }

    /** Exact typed managed payload or inline carrier proof, independently of the prior descriptor subset. */
    public static void requireExtentPayload(AcceptedSourceSnapshot snapshot, LanceBlobSelection selection,
            LanceBlobDescriptor descriptor, LanceReadObjectReceipt payload, LanceBlobMemberProof proof) {
        if (selection.getClosureProfileValue() != 2
                || !SourceSnapshotCodec.encodeExtent(snapshot, selection.getAcceptedSnapshot().getCatalog())
                        .equals(selection.getAcceptedSnapshot())) {
            throw new IllegalArgumentException("Typed Blob payload differs from its original accepted cell");
        }
        requireDescriptor(selection, descriptor);
        var receipt = NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), payload);
        int expectedRole = descriptor.getPlacement() == LanceBlobPlacement.LANCE_BLOB_PLACEMENT_INLINE ? 3 : 4;
        if (!LanceBlobMemberProofVerifier.requireExact(snapshot, selection.getExtentRoot(), proof, receipt)
                .equals(payload) || proof.getRole() != expectedRole) {
            throw new IllegalArgumentException("Typed Blob payload lacks its exact original carrier proof");
        }
        requirePayload(snapshot, descriptor, payload);
        requireInlineCarrier(selection, descriptor, payload);
    }

    /** Same actual owner and provider-specific Worker target remain required for typed descriptor planning. */
    public static AcceptedSourceSnapshot requireExtentPlanRequest(LanceBlobPlanRequest request, boolean qualifiedOss) {
        var snapshot = requireExtentSelection(request.getSelection(), request.getCatalog(), qualifiedOss);
        requireExtentRequestOwner(request.getUnknownFields().asMap().isEmpty(), snapshot,
                request.getSecurity().getTenantId(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs(), qualifiedOss,
                request.hasOriginalOssBlobTarget(), request.getOriginalOssBlobTarget());
        return snapshot;
    }

    /** Same independently joined plan, original selected root, and exact payload proof for a bounded typed range. */
    public static AcceptedSourceSnapshot requireExtentReadRequest(LanceBlobReadRequest request, boolean qualifiedOss) {
        var snapshot = requireExtentSelection(request.getSelection(), request.getCatalog(), qualifiedOss);
        requireExtentRequestOwner(request.getUnknownFields().asMap().isEmpty(), snapshot,
                request.getSecurity().getTenantId(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs(), qualifiedOss,
                request.hasOriginalOssBlobTarget(), request.getOriginalOssBlobTarget());
        requirePlan(request.getSelection(), request.getOriginalPlan());
        if (request.getOriginalPlan().getIsNull() || !request.hasPayload() || !request.hasPayloadMemberProof()) {
            throw new IllegalArgumentException("Typed Blob range requires its original planned carrier proof");
        }
        var descriptor = request.getOriginalPlan().getBlobDescriptor();
        requireExtentPayload(snapshot, request.getSelection(), descriptor, request.getPayload(),
                request.getPayloadMemberProof());
        requireRange(descriptor.getLength(), request.getRangeOffset(), request.getRangeLength());
        return snapshot;
    }

    private static void requireExtentRequestOwner(boolean canonical, AcceptedSourceSnapshot snapshot, String tenant,
            String execution, org.pangrova.protocol.v2.ExecutionOwnerIdentity owner, long epoch, long deadline,
            boolean qualifiedOss, boolean hasTarget, LanceOssBlobReadTarget target) {
        if (qualifiedOss != hasTarget) {
            throw new IllegalArgumentException("Typed original OSS Blob requires its actual Worker target");
        }
        if (qualifiedOss) requireOssTarget(target);
        requireRequestIdentity(canonical, snapshot, tenant, execution, owner, epoch, deadline);
    }

    /** Bounded proof-only directory lookup; a returned shape is not a selected original SQL receipt. */
    public static AcceptedSourceSnapshot requireExtentProofRequest(LanceBlobExtentProofRequest request,
            boolean qualifiedOss) {
        if (!request.hasCurrent() || request.getExtentRoleSha256().size() != 32
                || request.getAncestorsCount() > MAX_EXTENT_ANCESTORS) {
            throw new IllegalArgumentException("Original extent proof request is not bounded");
        }
        if (request.hasManifestPlan()) {
            if (request.getSuccessorDependencies()) {
                throw new IllegalArgumentException("Extent dependency and manifest modes are mutually exclusive");
            }
            return requireExtentManifestRequest(request, qualifiedOss);
        }
        if (request.getSuccessorDependencies() ? !request.getRelativePath().isEmpty()
                : !validExtentMemberPath(request.getRelativePath())) {
            throw new IllegalArgumentException("Original extent proof request has no bounded member path");
        }
        var current = requirePackReference(request.getCurrent(), request.getCatalog(), qualifiedOss);
        requireExtentRequestOwner(request.getUnknownFields().asMap().isEmpty(), current,
                request.getSecurity().getTenantId(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs(), qualifiedOss,
                request.hasOriginalOssBlobTarget(), request.getOriginalOssBlobTarget());
        var stable = request.getCurrent().getRoot().getSourceScopeSha256();
        long previous = current.version();
        var seenVersions = new HashSet<Long>();
        long packBytes = request.getCurrent().getRoot().getPackBytes();
        for (var ancestor : request.getAncestorsList()) {
            var historical = requirePackReference(ancestor, request.getCatalog(), qualifiedOss);
            long upperVersion = request.getSuccessorDependencies() ? current.version() : previous;
            if (historical.version() >= upperVersion || !seenVersions.add(historical.version())
                    || !ancestor.getRoot().getSourceScopeSha256().equals(stable)
                    || ancestor.getRoot().getBlobFieldId() != request.getCurrent().getRoot().getBlobFieldId()) {
                throw new IllegalArgumentException("Original extent ancestor differs from its descending source");
            }
            packBytes = Math.addExact(packBytes, ancestor.getRoot().getPackBytes());
            if (packBytes > MAX_METADATA_BYTES) {
                throw new IllegalArgumentException("Original extent proof pack roster exceeds its metadata grant");
            }
            previous = historical.version();
        }
        return current;
    }

    /** Same explicit command carries a manifest-only page or cell locator, never a data-object grant. */
    private static AcceptedSourceSnapshot requireExtentManifestRequest(LanceBlobExtentProofRequest request,
            boolean qualifiedOss) {
        var current = request.getCurrent();
        var plan = request.getManifestPlan();
        if (!request.getRelativePath().isEmpty() || request.getAncestorsCount() != 0
                || current.hasPack() || !current.hasSnapshot() || !current.hasRoot()
                || !current.getUnknownFields().asMap().isEmpty() || !plan.getUnknownFields().asMap().isEmpty()
                || !plan.hasManifest() || plan.getPageSize() <= 0 || plan.getPageSize() > 256
                || plan.getAfterPartitionId() < 0
                || plan.getAfterPartitionId() >= NativeDatasetReadReceiptPort.PARTITION_ID_LIMIT
                || (!plan.getHasCursor() && plan.getAfterPartitionId() != 0)
                || plan.getMaxFragments() < 0 || plan.getMaxFragments() > SplitPlanningBudget.DEFAULT_MAX_SPLITS) {
            throw new IllegalArgumentException("Typed manifest request differs from its bounded original mode");
        }
        var snapshot = SourceSnapshotCodec.decodeExtent(current.getSnapshot(), request.getCatalog());
        LanceBlobExtentProfile.requireRoot(current.getRoot(), snapshot);
        if (!snapshot.datasetUri().startsWith(qualifiedOss ? "oss://" : "s3://")
                || snapshot.manifestSize() > MAX_METADATA_BYTES
                || (plan.hasStableRowId() && (plan.getStableRowId() < 0
                        || plan.getStableRowId() >= current.getRoot().getRows() || plan.getPageSize() != 1
                        || plan.getHasCursor() || plan.getMaxFragments() <= 0))) {
            throw new IllegalArgumentException("Typed manifest locator differs from its original accepted extent");
        }
        var receipt = NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), plan.getManifest());
        var scope = new CatalogObjectMembership.Scope(snapshot.exactRevisionScopeSha256(), snapshot.datasetUri());
        var exact = receipt.toMembershipReceipt(scope);
        if (!exact.uri().equals(snapshot.datasetUri() + "/" + snapshot.manifestRelativePath())
                || exact.bytes() != snapshot.manifestSize()
                || !Sha256Digests.equalSha256(exact.sha256(), HexFormat.of().formatHex(snapshot.manifestSha256()))
                || !NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), receipt)
                        .equals(plan.getManifest())) {
            throw new IllegalArgumentException("Typed manifest locator requires the exact original manifest receipt");
        }
        requireExtentRequestOwner(request.getUnknownFields().asMap().isEmpty(), snapshot,
                request.getSecurity().getTenantId(), request.getExecutionId(), request.getExecutionOwner(),
                request.getControlEpoch(), request.getDeadlineEpochMs(), qualifiedOss,
                request.hasOriginalOssBlobTarget(), request.getOriginalOssBlobTarget());
        return snapshot;
    }

    static AcceptedSourceSnapshot requirePackReference(LanceBlobExtentPackReference value,
            CatalogExecutionBinding catalog, boolean qualifiedOss) {
        if (!value.getUnknownFields().asMap().isEmpty() || !value.hasSnapshot()
                || !value.hasRoot() || !value.hasPack()) {
            throw new IllegalArgumentException("Original extent pack reference is incomplete");
        }
        var snapshot = SourceSnapshotCodec.decodeExtent(value.getSnapshot(), catalog);
        var root = value.getRoot();
        LanceBlobExtentProfile.requireRoot(root, snapshot);
        var receipt = NativeDatasetReadReceiptCodec.decodeObject(snapshot.datasetUri(), value.getPack());
        var scope = new CatalogObjectMembership.Scope(snapshot.exactRevisionScopeSha256(), snapshot.datasetUri());
        var member = receipt.toMembershipReceipt(scope);
        String hash = HexFormat.of().formatHex(root.getPackSha256().toByteArray());
        String path = "_pangrova/blob-extents/" + snapshot.membershipId() + "/" + hash + ".bin";
        if (!snapshot.datasetUri().startsWith(qualifiedOss ? "oss://" : "s3://")
                || !member.uri().equals(snapshot.datasetUri() + "/" + path)
                || member.bytes() != root.getPackBytes() || !Sha256Digests.equalSha256(member.sha256(), hash)
                || !NativeDatasetReadReceiptCodec.encodeObject(snapshot.datasetUri(), receipt)
                        .equals(value.getPack())) {
            throw new IllegalArgumentException("Original extent pack receipt differs from its accepted descriptor");
        }
        return snapshot;
    }

    private static boolean validExtentMemberPath(String path) {
        if (path.length() > 1024 || !path.matches("(data|_blobs)/[A-Za-z0-9/._-]+")) return false;
        AcceptedSourceSnapshot.requireRelativePath(path);
        return true;
    }

    /** Exactly one bounded proof, authenticated prior need, or joined absence; SQL still resolves the exact receipt. */
    public static void requireExtentProofResult(LanceBlobExtentProofRequest request, LanceBlobExtentProofResult result,
            boolean qualifiedOss) {
        var current = requireExtentProofRequest(request, qualifiedOss);
        int outcomes = (result.hasMember() ? 1 : 0) + (result.hasPrior() ? 1 : 0)
                + (result.getAbsent() ? 1 : 0) + (result.hasManifestPlan() ? 1 : 0)
                + (result.getDependenciesComplete() ? 1 : 0);
        if (!result.getUnknownFields().asMap().isEmpty() || !result.getSdkJoined() || outcomes != 1
                || request.hasManifestPlan() != result.hasManifestPlan()
                || (request.getSuccessorDependencies()
                        ? !result.hasPrior() && !result.getDependenciesComplete() : result.getDependenciesComplete())
                || !ProtocolChecksums.sha256(request.toByteArray()).getDigest().equals(result.getRequestSha256())) {
            throw new IllegalArgumentException("Extent proof result differs from the original joined request");
        }
        if (result.hasManifestPlan()) {
            requireExtentManifestResult(request, current, result.getManifestPlan());
        } else if (result.hasMember()) {
            if (!result.getMember().getRelativePath().equals(request.getRelativePath())) {
                throw new IllegalArgumentException("Extent proof differs from the original requested member");
            }
            LanceBlobMemberProofVerifier.requireShape(current, result.getMember());
        } else if (result.hasPrior()) {
            var prior = result.getPrior();
            long lastVersion = request.getSuccessorDependencies() || request.getAncestorsCount() == 0
                    ? current.version()
                    : request.getAncestors(request.getAncestorsCount() - 1).getRoot().getVersion();
            if (!prior.getUnknownFields().asMap().isEmpty() || prior.getVersion() < 1
                    || prior.getVersion() >= lastVersion
                    || (request.getSuccessorDependencies() && request.getAncestorsList().stream()
                            .anyMatch(ancestor -> ancestor.getRoot().getVersion() == prior.getVersion()))
                    || prior.getReceiptSha256().size() != 32 || prior.getPageSha256().size() != 32
                    || prior.getOffset() < 0 || prior.getLength() <= 0 || prior.getLength() > MAX_EXTENT_PAGE_BYTES
                    || prior.getOffset() > MAX_EXTENT_PACK_BYTES - prior.getLength()) {
                throw new IllegalArgumentException("Extent prior need differs from the original bounded directory");
            }
        }
    }

    private static void requireExtentManifestResult(LanceBlobExtentProofRequest request,
            AcceptedSourceSnapshot snapshot, LanceBlobExtentManifestResult result) {
        var plan = request.getManifestPlan();
        if (!result.getUnknownFields().asMap().isEmpty() || !result.hasScan()) {
            throw new IllegalArgumentException("Typed manifest result lacks its original joined page");
        }
        var scan = result.getScan();
        var accepted = request.getCurrent().getSnapshot();
        if (!scan.getUnknownFields().asMap().isEmpty() || !scan.getAcceptedSnapshot().equals(accepted)
                || !scan.getManifestSha256().equals(accepted.getManifestSha256())
                || !scan.getPhysicalSchemaSha256().equals(accepted.getPhysicalSchemaSha256())
                || !scan.getRetainedManifest().equals(plan.getManifest()) || scan.getVersion() != snapshot.version()
                || scan.getTotalPartitions() < scan.getPartitionsCount()
                || scan.getTotalPartitions() > NativeDatasetReadReceiptPort.PARTITION_ID_LIMIT
                || scan.getPartitionsCount() > plan.getPageSize() || scan.hasSelectedRows()
                || scan.getOriginalFieldsCount() != 0 || scan.hasNextFieldId()
                || result.getSemanticSchemaSha256().size() != 32
                || result.getBlobFieldName().isBlank() || result.getBlobFieldNameBytes().size() > 1024
                || (scan.hasRetainedMetadataReadBytes()
                        && (scan.getRetainedMetadataReadBytes() < snapshot.manifestSize()
                                || scan.getRetainedMetadataReadBytes() > MAX_METADATA_BYTES))) {
            throw new IllegalArgumentException("Typed manifest result differs from the exact accepted revision");
        }
        requireExtentManifestPartitions(plan, scan, accepted);
        if (plan.hasStableRowId()) {
            requireExtentManifestCell(plan, scan, result);
        } else if (scan.hasOriginalOssBlobLocation() || result.getDescriptorObjectsCount() != 0) {
            throw new IllegalArgumentException("Typed manifest page returned unsolicited cell requirements");
        }
    }

    private static void requireExtentManifestPartitions(LanceBlobExtentManifestPlan plan,
            org.pangrova.protocol.v2.DatasetScanPartitionsResult scan,
            org.pangrova.protocol.v2.AcceptedSourceSnapshotRef accepted) {
        long previous = plan.getHasCursor() ? plan.getAfterPartitionId() : -1;
        for (var partition : scan.getPartitionsList()) {
            if (!partition.getUnknownFields().asMap().isEmpty() || !partition.getAcceptedSnapshot().equals(accepted)
                    || !partition.getManifestSha256().equals(accepted.getManifestSha256())
                    || !partition.getPhysicalSchemaSha256().equals(accepted.getPhysicalSchemaSha256())
                    || partition.hasExactReadReceipts() || partition.hasExternalLance()
                    || partition.getPartitionId() <= previous
                    || partition.getPartitionId() >= NativeDatasetReadReceiptPort.PARTITION_ID_LIMIT
                    || partition.getPhysicalRows() < 0
                    || partition.getPhysicalRows() > NativeDatasetReadReceiptPort.MAX_PARTITION_ROWS
                    || (partition.hasVisibleRows() && partition.getVisibleRows() != partition.getPhysicalRows())) {
                throw new IllegalArgumentException("Typed manifest partition is not its original physical page");
            }
            previous = partition.getPartitionId();
        }
        if (scan.getHasMore() ? scan.getPartitionsCount() == 0 || scan.getNextPartitionId() != previous
                : scan.getNextPartitionId() != 0) {
            throw new IllegalArgumentException("Typed manifest continuation differs from its original final partition");
        }
    }

    private static void requireExtentManifestCell(LanceBlobExtentManifestPlan plan,
            org.pangrova.protocol.v2.DatasetScanPartitionsResult scan, LanceBlobExtentManifestResult result) {
        var location = scan.getOriginalOssBlobLocation();
        if (!scan.hasOriginalOssBlobLocation() || !location.getUnknownFields().asMap().isEmpty()
                || scan.getPartitionsCount() != 1 || scan.getHasMore() || scan.getNextPartitionId() != 0
                || location.getRowOrdinal() != plan.getStableRowId() || location.getInspectedFragments() <= 0
                || location.getInspectedFragments() > plan.getMaxFragments()
                || location.getInspectedFragments() > scan.getTotalPartitions()
                || result.getDescriptorObjectsCount() <= 0
                || result.getDescriptorObjectsCount() > MAX_DESCRIPTOR_OBJECTS
                || result.getSemanticSchemaSha256().size() != 32) {
            throw new IllegalArgumentException("Typed manifest cell differs from its bounded original locator");
        }
        var partition = scan.getPartitions(0);
        if (location.getPhysicalOffset() < 0 || location.getPhysicalOffset() >= partition.getPhysicalRows()
                || !partition.hasVisibleRows() || partition.getVisibleRows() != partition.getPhysicalRows()) {
            throw new IllegalArgumentException("Typed Blob locator is outside its original physical partition");
        }
        String previous = "";
        for (var requirement : result.getDescriptorObjectsList()) {
            String path = requirement.getRelativePath();
            if (!requirement.getUnknownFields().asMap().isEmpty() || !path.startsWith("data/")
                    || !validExtentMemberPath(path) || path.compareTo(previous) <= 0
                    || (requirement.hasExpectedSizeBytes() && (requirement.getExpectedSizeBytes() <= 0
                            || requirement.getExpectedSizeBytes() > 64L * 1024 * 1024))) {
                throw new IllegalArgumentException(
                        "Typed manifest descriptor need is not an original bounded DATA path");
            }
            previous = path;
        }
    }

    /** After exact result validation, account an absent actual byte echo at the full original metadata grant. */
    public static long extentManifestConsumedBytes(LanceBlobExtentProofResult result) {
        if (!result.hasManifestPlan() || !result.getManifestPlan().hasScan() || !result.getSdkJoined()) {
            throw new IllegalArgumentException("No joined typed manifest result");
        }
        var scan = result.getManifestPlan().getScan();
        if (!scan.hasRetainedMetadataReadBytes()) return MAX_METADATA_BYTES;
        long bytes = scan.getRetainedMetadataReadBytes();
        if (bytes <= 0 || bytes > MAX_METADATA_BYTES) {
            throw new IllegalArgumentException("Invalid joined typed manifest byte receipt");
        }
        return bytes;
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
        if (request.hasPayloadMemberProof()) {
            throw new IllegalArgumentException("Legacy Blob range cannot carry an extent member proof");
        }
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
        requireRangeResult(request, result);
    }

    public static void requireExtentResult(LanceBlobReadRequest request, LanceBlobReadResult result,
            boolean qualifiedOss) {
        requireExtentReadRequest(request, qualifiedOss);
        requireRangeResult(request, result);
    }

    private static void requireRangeResult(LanceBlobReadRequest request, LanceBlobReadResult result) {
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
