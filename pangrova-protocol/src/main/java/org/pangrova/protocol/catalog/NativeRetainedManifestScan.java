package org.pangrova.protocol.catalog;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeDatasetOriginalField;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;
import org.pangrova.protocol.v2.DatasetScanPartitionsResult;
import org.pangrova.protocol.v2.RuntimeCommandResponse;

import java.util.HashSet;
import java.util.List;

/** Original immutable manifest-only discovery. No data object, current-path access or row read is authorized. */
public final class NativeRetainedManifestScan {
    public static final long MAX_METADATA_BYTES = 8L * 1024 * 1024;

    private enum Mode { ORDINARY, OSS_BLOB, OSS_SELECTED }

    private NativeRetainedManifestScan() {}

    /** The original accepted catalog closure supplies the manifest revision independently of any physical partition. */
    public static void attach(DatasetScanPartitionsRequest.Builder request, AcceptedSourceSnapshot original,
            AcceptedSourceClosure closure, long metadataBudgetBytes) {
        attach(request, original, closure, metadataBudgetBytes, Mode.ORDINARY);
    }

    @org.pangrova.common.api.annotation.Internal
    public static void attachQualifiedOssBlob(DatasetScanPartitionsRequest.Builder request,
            AcceptedSourceSnapshot original, AcceptedSourceClosure closure, long metadataBudgetBytes) {
        attach(request, original, closure, metadataBudgetBytes, Mode.OSS_BLOB);
    }

    /** Scope-bound directory-free enumeration for the original non-Blob Dataset read. */
    @org.pangrova.common.api.annotation.Internal
    public static void attachQualifiedOssSelected(DatasetScanPartitionsRequest.Builder request,
            AcceptedSourceSnapshot original, AcceptedSourceClosure closure, long metadataBudgetBytes) {
        attach(request, original, closure, metadataBudgetBytes, Mode.OSS_SELECTED);
    }

    private static void attach(DatasetScanPartitionsRequest.Builder request, AcceptedSourceSnapshot original,
            AcceptedSourceClosure closure, long metadataBudgetBytes, Mode mode) {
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
        requireMode(request, original, Mode.ORDINARY);
    }

    @org.pangrova.common.api.annotation.Internal
    public static AcceptedSourceSnapshot requireQualifiedOssBlobMode(DatasetScanPartitionsRequest request) {
        var original = SourceSnapshotCodec.decode(request.getAcceptedSnapshot(), request.getCatalog());
        requireMode(request, original, Mode.OSS_BLOB);
        return original;
    }

    @org.pangrova.common.api.annotation.Internal
    public static AcceptedSourceSnapshot requireQualifiedOssSelectedMode(DatasetScanPartitionsRequest request) {
        var original = SourceSnapshotCodec.decode(request.getAcceptedSnapshot(), request.getCatalog());
        requireMode(request, original, Mode.OSS_SELECTED);
        return original;
    }

    private static void requireMode(DatasetScanPartitionsRequest request, AcceptedSourceSnapshot original,
            Mode mode) {
        boolean qualifiedOss = mode != Mode.ORDINARY;
        if ((mode == Mode.OSS_BLOB) != request.hasOriginalOssBlobOwner()
                || (mode == Mode.OSS_SELECTED) != request.hasOriginalOssSelectedOwner()
                || (qualifiedOss && !request.getUnknownFields().asMap().isEmpty())) {
            throw new IllegalArgumentException("Original OSS scan requires its private registered read owner");
        }
        if (mode == Mode.OSS_BLOB) {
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
        if (mode == Mode.OSS_SELECTED) {
            var owner = request.getOriginalOssSelectedOwner();
            var execution = owner.getExecutionOwner();
            if (original.exactRevisionScopeSha256().isEmpty() || request.getDeadlineEpochMs() <= 0
                    || request.getPageSize() < 1 || request.getPageSize() > 256
                    || request.getAfterPartitionId() < 0
                    || request.getAfterPartitionId() >= NativeDatasetReadReceiptPort.PARTITION_ID_LIMIT
                    || (!request.getHasCursor() && request.getAfterPartitionId() != 0)
                    || !owner.getUnknownFields().asMap().isEmpty() || owner.getExecutionId().isBlank()
                    || owner.getControlEpoch() <= 0 || owner.getWorkerId().isBlank() || !owner.hasWorker()
                    || !owner.hasExecutionOwner() || !execution.getUnknownFields().asMap().isEmpty()
                    || execution.getOwnerId().isBlank() || execution.getOwnerIncarnation().isBlank()
                    || execution.getFencingToken() <= 0) {
                throw new IllegalArgumentException("Original OSS partition scan requires one bounded owned page");
            }
            org.pangrova.protocol.execution.identity.WorkerExecutionIdentity.from(owner.getWorker());
        }
        if (request.getIncludeOriginalFields() && (qualifiedOss
                || original.exactRevisionScopeSha256().isEmpty() || !original.datasetUri().startsWith("s3://")
                || request.getPageSize() != 1 || request.getHasCursor() || request.getAfterPartitionId() != 0)) {
            throw new IllegalArgumentException("Original field observation requires the retained first S3 page");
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
        try {
            if (!response.getSuccess()) throw new IllegalArgumentException("Manifest discovery did not succeed");
            var result = response.getPayload().unpack(DatasetScanPartitionsResult.class);
            originalFields(request, result);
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
                return 0;
            }
            long consumed = result.getRetainedMetadataReadBytes();
            if (!result.hasRetainedMetadataReadBytes()
                    || consumed < request.getRetainedManifest().getRevision().getSizeBytes()
                    || consumed > request.getMetadataBudgetBytes()) {
                throw new IllegalArgumentException("Manifest discovery lacks its actual bounded joined read receipt");
            }
            return consumed;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Native manifest discovery response is malformed", malformed);
        }
    }

    /** Validates and returns only the official fields from a joined, exact original response. */
    @org.pangrova.common.api.annotation.Internal
    public static List<NativeDatasetOriginalField> originalFields(DatasetScanPartitionsRequest request,
            RuntimeCommandResponse response) {
        requireResult(request, response);
        try {
            return originalFields(request, response.getPayload().unpack(DatasetScanPartitionsResult.class));
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Native original field response is malformed", malformed);
        }
    }

    private static List<NativeDatasetOriginalField> originalFields(DatasetScanPartitionsRequest request,
            DatasetScanPartitionsResult result) {
        int count = result.getOriginalFieldsCount();
        if (request.getIncludeOriginalFields() ? count == 0 || count > 256 : count != 0) {
            throw new IllegalArgumentException("Original field roster differs from its bounded request");
        }
        var ids = new HashSet<Integer>();
        var names = new HashSet<String>();
        return result.getOriginalFieldsList().stream().map(field -> {
            if (!field.hasFieldId() || !field.getUnknownFields().asMap().isEmpty()
                    || !ids.add(field.getFieldId()) || !names.add(field.getName())) {
                throw new IllegalArgumentException("Original dataset field is absent or duplicated");
            }
            return new NativeDatasetOriginalField(field.getFieldId(), field.getName());
        }).toList();
    }
}
