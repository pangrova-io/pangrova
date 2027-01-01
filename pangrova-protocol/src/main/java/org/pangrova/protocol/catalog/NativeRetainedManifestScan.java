package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.NativeDatasetReadMode;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeDatasetOriginalField;
import org.pangrova.connector.api.metadata.NativeDatasetOriginalSchema;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;
import org.pangrova.protocol.v2.DatasetScanPartitionsResult;
import org.pangrova.protocol.v2.LanceOssBlobLocationResult;
import org.pangrova.protocol.v2.LanceSelectedStableRows;
import org.pangrova.protocol.v2.RuntimeCommandResponse;

import java.util.Optional;
import java.util.OptionalInt;

/** Original immutable manifest-only discovery. No data object, current-path access or row read is authorized. */
public final class NativeRetainedManifestScan {
    public static final long MAX_METADATA_BYTES = 8L * 1024 * 1024;


    private NativeRetainedManifestScan() {}

    /** The original accepted catalog closure supplies the manifest revision independently of any physical partition. */
    public static void attach(DatasetScanPartitionsRequest.Builder request, AcceptedSourceSnapshot original,
            AcceptedSourceClosure closure, long metadataBudgetBytes) {
        attach(request, original, closure, metadataBudgetBytes, NativeDatasetReadMode.ORDINARY);
    }

    @org.pangrova.common.api.annotation.Internal
    public static void attachQualifiedOssBlob(DatasetScanPartitionsRequest.Builder request,
            AcceptedSourceSnapshot original, AcceptedSourceClosure closure, long metadataBudgetBytes) {
        attach(request, original, closure, metadataBudgetBytes, NativeDatasetReadMode.OSS_BLOB);
    }

    /** Scope-bound directory-free enumeration for the original non-Blob Dataset read. */
    @org.pangrova.common.api.annotation.Internal
    public static void attachQualifiedOssSelected(DatasetScanPartitionsRequest.Builder request,
            AcceptedSourceSnapshot original, AcceptedSourceClosure closure, long metadataBudgetBytes) {
        attach(request, original, closure, metadataBudgetBytes, NativeDatasetReadMode.OSS_SELECTED);
    }

    private static void attach(DatasetScanPartitionsRequest.Builder request, AcceptedSourceSnapshot original,
            AcceptedSourceClosure closure, long metadataBudgetBytes, NativeDatasetReadMode mode) {
        closure.requireLegacy();
        if (request.hasRetainedManifest() || request.getMetadataBudgetBytes() != 0
                || original.exactRevisionScopeSha256().isEmpty()
                || !SourceRetentionIdentity.from(original).equals(closure.publication())
                || !SourceSnapshotCodec.encode(original, request.getCatalog()).equals(request.getAcceptedSnapshot())) {
            throw new IllegalArgumentException("Manifest discovery requires the original accepted publication");
        }
        var receipt = NativeDatasetReadReceiptCodec.encodeObject(original.datasetUri(), closure.manifest());
        request.setRetainedManifest(receipt).setMetadataBudgetBytes(metadataBudgetBytes);
        requireMode(request.build(), original, mode);
    }

    /** Exact-scope requests never silently enter the ordinary, unversioned storage route. */
    public static void requireMode(DatasetScanPartitionsRequest request, AcceptedSourceSnapshot original) {
        requireMode(request, original, NativeDatasetReadMode.ORDINARY);
    }

    @org.pangrova.common.api.annotation.Internal
    public static AcceptedSourceSnapshot requireQualifiedOssBlobMode(DatasetScanPartitionsRequest request) {
        var original = SourceSnapshotCodec.decode(request.getAcceptedSnapshot(), request.getCatalog());
        requireMode(request, original, NativeDatasetReadMode.OSS_BLOB);
        return original;
    }

    @org.pangrova.common.api.annotation.Internal
    public static AcceptedSourceSnapshot requireQualifiedOssSelectedMode(DatasetScanPartitionsRequest request) {
        var original = SourceSnapshotCodec.decode(request.getAcceptedSnapshot(), request.getCatalog());
        requireMode(request, original, NativeDatasetReadMode.OSS_SELECTED);
        return original;
    }

    private static void requireMode(DatasetScanPartitionsRequest request, AcceptedSourceSnapshot original,
            NativeDatasetReadMode mode) {
        boolean qualifiedOss = mode != NativeDatasetReadMode.ORDINARY;
        if (!request.getOriginalSchemaAuthorizationScope().isEmpty()
                && (mode != NativeDatasetReadMode.OSS_SELECTED || !request.getIncludeOriginalFields())) {
            throw new IllegalArgumentException("Schema authority belongs only to original OSS field observation");
        }
        if ((mode == NativeDatasetReadMode.OSS_BLOB) != request.hasOriginalOssBlobOwner()
                || (mode == NativeDatasetReadMode.OSS_SELECTED) != request.hasOriginalOssSelectedOwner()
                || (qualifiedOss && !request.getUnknownFields().asMap().isEmpty())) {
            throw new IllegalArgumentException("Original OSS scan requires its private registered read owner");
        }
        if (mode == NativeDatasetReadMode.OSS_BLOB) {
            var owner = request.getOriginalOssBlobOwner();
            if (original.exactRevisionScopeSha256().isEmpty() || request.getPageSize() != 1
                    || request.getDeadlineEpochMs() <= 0 || request.getAfterPartitionId() < 0
                    || (!request.getHasCursor() && request.getAfterPartitionId() != 0)
                    || !owner.getUnknownFields().asMap().isEmpty() || owner.getExecutionId().isBlank()
                    || owner.getControlEpoch() <= 0 || !owner.hasExecutionOwner()
                    || owner.getExecutionOwner().getOwnerId().isBlank()
                    || owner.getExecutionOwner().getOwnerIncarnation().isBlank()
                    || owner.getExecutionOwner().getFencingToken() <= 0 || !owner.hasTarget()) {
                throw new IllegalArgumentException("Original OSS held-media scan requires one bounded owned page");
            }
            NativeLanceBlobCodec.requireOssTarget(owner.getTarget());
        }
        if (mode == NativeDatasetReadMode.OSS_SELECTED) {
            if (original.exactRevisionScopeSha256().isEmpty() || request.getDeadlineEpochMs() <= 0
                    || request.getPageSize() < 1 || request.getPageSize() > 256
                    || request.getAfterPartitionId() < 0
                    || request.getAfterPartitionId() >= NativeDatasetReadReceiptPort.PARTITION_ID_LIMIT
                    || (!request.getHasCursor() && request.getAfterPartitionId() != 0)) {
                throw new IllegalArgumentException("Original OSS partition scan requires one bounded owned page");
            }
            LanceOssSelectedReadQualification.requireOriginalOwner(request.getOriginalOssSelectedOwner());
        }
        if (request.hasOriginalOssBlobLocation()) {
            var location = request.getOriginalOssBlobLocation();
            if (mode != NativeDatasetReadMode.OSS_BLOB || request.getHasCursor() || request.getAfterPartitionId() != 0
                    || !location.getUnknownFields().asMap().isEmpty() || location.getRowOrdinal() < 0
                    || location.getRowOrdinal() >= location.getExpectedRows() || location.getMaxFragments() <= 0
                    || location.getMaxFragments() > SplitPlanningBudget.DEFAULT_MAX_SPLITS) {
                throw new IllegalArgumentException("OSS Blob location needs its registered read owner and budget");
            }
        }
        boolean ossObservation = mode == NativeDatasetReadMode.OSS_SELECTED
                && (request.hasDeleteSelection() || request.getIncludeOriginalFields());
        if ((request.getIncludeOriginalFields() || request.hasDeleteSelection()) && ((qualifiedOss && !ossObservation)
                || original.exactRevisionScopeSha256().isEmpty()
                || !original.datasetUri().startsWith(ossObservation ? "oss://" : "s3://")
                || request.getPageSize() != 1 || request.getHasCursor() || request.getAfterPartitionId() != 0)) {
            throw new IllegalArgumentException("Original observation requires the qualified first retained page");
        }
        if (request.hasDeleteSelection()) {
            var selection = request.getDeleteSelection();
            var receipts = selection.getReceipts();
            var eq = selection.getBigintEquality();
            if (request.getIncludeOriginalFields() || !selection.getUnknownFields().asMap().isEmpty()
                    || !(selection.getAllVisible() || (selection.hasBigintEquality()
                        && eq.getUnknownFields().asMap().isEmpty()
                        && eq.getFieldName().matches("[A-Za-z][A-Za-z0-9_]{0,1023}")))
                    || !receipts.getManifest().equals(request.getRetainedManifest())
                    || receipts.getPhysicalProjectionCount() != 0
                    || receipts.getObjectsCount() != receipts.getCompleteDataObjects()
                    || !receipts.getSelectedMembershipSha256().equals(receipts.getCompleteMembershipSha256())) {
                throw new IllegalArgumentException("Stable row selection requires a complete bound predicate source");
            }
            NativeDatasetReadReceiptCodec.decodeSelection(receipts, original, Optional.empty());
        }
        if (original.exactRevisionScopeSha256().isEmpty()) {
            if (request.hasRetainedManifest() || request.getMetadataBudgetBytes() != 0) {
                throw new IllegalArgumentException("Ordinary discovery has no retained revision or budget");
            }
            return;
        }
        if (!request.hasRetainedManifest() || request.getMetadataBudgetBytes() < original.manifestSize()
                || request.getMetadataBudgetBytes() > MAX_METADATA_BYTES
                || request.getSecurity().getPrincipal().isBlank()
                || !original.tenant().equals(request.getSecurity().getTenantId())
                || !original.datasetUri().equals(request.getDatasetUri()) || original.version() != request.getVersion()
                || !original.datasetUri().startsWith(qualifiedOss ? "oss://" : "s3://")
                || !request.getPhysicalSchemaSha256().equals(request.getAcceptedSnapshot().getPhysicalSchemaSha256())
                || !SourceSnapshotCodec.encode(original, request.getCatalog()).equals(request.getAcceptedSnapshot())) {
            throw new IllegalArgumentException("Retained scan requires its bounded historical manifest and principal");
        }
        var receipt = request.getRetainedManifest();
        var member = NativeDatasetReadReceiptCodec.decodeObject(original.datasetUri(), receipt)
                .toMembershipReceipt(new CatalogObjectMembership.Scope(original.exactRevisionScopeSha256(),
                        original.datasetUri()));
        if (!original.manifestRelativePath().equals(receipt.getRelativePath())
                || member.bytes() != original.manifestSize()
                || !request.getAcceptedSnapshot().getManifestSha256().equals(receipt.getContentSha256())) {
            throw new IllegalArgumentException("Original manifest object differs from its frozen snapshot");
        }
    }

    /** A joined exact-revision echo is required before releasing the metadata owner or handing out a partition. */
    public static long requireResult(DatasetScanPartitionsRequest request, RuntimeCommandResponse response) {
        return observation(request, response).consumedBytes();
    }

    /** Retain the field allocation boundary only alongside its joined exact revision receipt. */
    @org.pangrova.common.api.annotation.Internal
    public record Observation(long consumedBytes, Optional<NativeDatasetOriginalSchema> schema,
            Optional<LanceSelectedStableRows> selectedRows, Optional<LanceOssBlobLocationResult> blobLocation) {}

    /** Join the exact response, validating its requested field roster before returning any read credit. */
    @org.pangrova.common.api.annotation.Internal
    public static Observation observation(DatasetScanPartitionsRequest request, RuntimeCommandResponse response) {
        try {
            if (!response.getSuccess()) throw new IllegalArgumentException("Manifest discovery did not succeed");
            var result = response.getPayload().unpack(DatasetScanPartitionsResult.class);
            if (request.hasProtectedManifestInput() || request.hasOrdinaryScalarManifest() || result.getPartitionsList().stream().anyMatch(
                    p -> !p.getProtectedLanceSqlPin().isEmpty() || !p.getOrdinaryLanceScalarPin().isEmpty() || p.hasProtectedLanceScalarRead() || p.hasOrdinaryLanceScalarRead() || p.hasLanceQualityRead() || !p.getLanceQualityPin().isEmpty())) {
                throw new IllegalArgumentException("Protected SQL metadata cannot authorize retained physical discovery");
            }
            var schema = originalSchema(request, result);
            var rows = selectedRows(request, result);
            var location = blobLocation(request, result);
            if (request.hasRetainedManifest() != result.hasRetainedManifest() || (request.hasRetainedManifest()
                    && (!request.getRetainedManifest().equals(result.getRetainedManifest())
                    || !request.getAcceptedSnapshot().equals(result.getAcceptedSnapshot())
                    || !request.getAcceptedSnapshot().getManifestSha256().equals(result.getManifestSha256())
                    || !request.getPhysicalSchemaSha256().equals(result.getPhysicalSchemaSha256())
                    || request.getVersion() != result.getVersion()))) {
                throw new IllegalArgumentException("Manifest discovery completed for another revision");
            }
            if (!request.hasRetainedManifest()) {
                if (result.hasRetainedMetadataReadBytes()) {
                    throw new IllegalArgumentException("Ordinary manifest discovery has no retained byte receipt");
                }
                return new Observation(0, schema, rows, location);
            }
            long consumed = result.getRetainedMetadataReadBytes();
            if (!result.hasRetainedMetadataReadBytes()
                    || consumed < request.getRetainedManifest().getRevision().getSizeBytes()
                    || consumed > request.getMetadataBudgetBytes()) {
                throw new IllegalArgumentException("Manifest discovery lacks its actual bounded joined read receipt");
            }
            return new Observation(consumed, schema, rows, location);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Native manifest discovery response is malformed", malformed);
        }
    }

    private static Optional<LanceOssBlobLocationResult> blobLocation(DatasetScanPartitionsRequest request,
            DatasetScanPartitionsResult result) {
        if (request.hasOriginalOssBlobLocation() != result.hasOriginalOssBlobLocation()) {
            throw new IllegalArgumentException("Missing or unsolicited OSS Blob location");
        }
        if (!result.hasOriginalOssBlobLocation()) return Optional.empty();
        var probe = request.getOriginalOssBlobLocation();
        var location = result.getOriginalOssBlobLocation();
        if (!request.hasOriginalOssBlobOwner() || !request.hasRetainedManifest()
                || !location.getUnknownFields().asMap().isEmpty() || result.getPartitionsCount() != 1
                || result.getHasMore() || result.getNextPartitionId() != 0
                || location.getRowOrdinal() != probe.getRowOrdinal() || location.getInspectedFragments() <= 0
                || location.getInspectedFragments() > probe.getMaxFragments()
                || location.getInspectedFragments() > result.getTotalPartitions()) {
            throw new IllegalArgumentException("OSS Blob location differs from its original bounded request");
        }
        var part = result.getPartitions(0);
        if (location.getPhysicalOffset() < 0 || location.getPhysicalOffset() >= part.getPhysicalRows()
                || !part.hasVisibleRows() || part.getVisibleRows() != part.getPhysicalRows()) {
            throw new IllegalArgumentException("OSS Blob location is outside its original physical partition");
        }
        return Optional.of(location);
    }

    private static Optional<LanceSelectedStableRows> selectedRows(DatasetScanPartitionsRequest request,
            DatasetScanPartitionsResult result) {
        if (request.hasDeleteSelection() != result.hasSelectedRows()) {
            throw new IllegalArgumentException("Missing or unsolicited stable row selection");
        }
        if (!result.hasSelectedRows()) return Optional.empty();
        var selected = result.getSelectedRows();
        long count = selected.getVisibleRows();
        var ids = selected.getStableRowIdsList();
        if (!request.hasRetainedManifest() || !selected.getUnknownFields().asMap().isEmpty()
                || count < ids.size() || count > NativeDatasetMutationCodec.MAX_PHYSICAL_ROWS
                || (request.getDeleteSelection().getAllVisible() && ids.size() != count)) {
            throw new IllegalArgumentException("Stable row selection differs from its bounded visible population");
        }
        for (int i = 1; i < ids.size(); i++) {
            if (Long.compareUnsigned(ids.get(i - 1), ids.get(i)) >= 0) {
                throw new IllegalArgumentException("Stable rows must be strictly ordered by unsigned identity");
            }
        }
        return Optional.of(selected);
    }

    private static Optional<NativeDatasetOriginalSchema> originalSchema(DatasetScanPartitionsRequest request,
            DatasetScanPartitionsResult result) {
        int count = result.getOriginalFieldsCount();
        if (!request.getIncludeOriginalFields()) {
            if (count != 0 || result.hasNextFieldId()) {
                throw new IllegalArgumentException("Unrequested original dataset fields or allocation boundary");
            }
            return Optional.empty();
        }
        if (!request.hasRetainedManifest()
                || !(request.getDatasetUri().startsWith("s3://") || request.hasOriginalOssSelectedOwner())
                || request.getPageSize() != 1 || request.getHasCursor() || request.getAfterPartitionId() != 0
                || count == 0 || count > 256) {
            throw new IllegalArgumentException("Original field roster differs from its bounded request");
        }
        var fields = result.getOriginalFieldsList().stream().map(field -> {
            if (!field.hasFieldId() || !field.getUnknownFields().asMap().isEmpty()) {
                throw new IllegalArgumentException("Invalid original dataset field");
            }
            return new NativeDatasetOriginalField(field.getFieldId(), field.getName());
        }).toList();
        return Optional.of(new NativeDatasetOriginalSchema(fields,
                result.hasNextFieldId() ? OptionalInt.of(result.getNextFieldId()) : OptionalInt.empty()));
    }
}
