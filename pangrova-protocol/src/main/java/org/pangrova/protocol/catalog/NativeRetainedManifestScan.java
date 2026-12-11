package org.pangrova.protocol.catalog;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;
import org.pangrova.protocol.v2.DatasetScanPartitionsResult;
import org.pangrova.protocol.v2.RuntimeCommandResponse;

/** Original immutable manifest-only discovery. No data object, current-path access or row read is authorized. */
public final class NativeRetainedManifestScan {
    public static final long MAX_METADATA_BYTES = 8L * 1024 * 1024;

    private NativeRetainedManifestScan() {}

    /** The original accepted catalog closure supplies the manifest revision independently of any physical partition. */
    public static void attach(DatasetScanPartitionsRequest.Builder request, AcceptedSourceSnapshot original,
            AcceptedSourceClosure closure, long metadataBudgetBytes) {
        attach(request, original, closure, metadataBudgetBytes, false);
    }

    @org.pangrova.common.api.annotation.Internal
    public static void attachQualifiedOssBlob(DatasetScanPartitionsRequest.Builder request,
            AcceptedSourceSnapshot original, AcceptedSourceClosure closure, long metadataBudgetBytes) {
        attach(request, original, closure, metadataBudgetBytes, true);
    }

    private static void attach(DatasetScanPartitionsRequest.Builder request, AcceptedSourceSnapshot original,
            AcceptedSourceClosure closure, long metadataBudgetBytes, boolean qualifiedOss) {
        if (request.hasRetainedManifest() || request.getMetadataBudgetBytes() != 0
                || original.exactRevisionScopeSha256().isEmpty()
                || !SourceRetentionIdentity.from(original).equals(closure.publication())
                || !SourceSnapshotCodec.encode(original, request.getCatalog()).equals(request.getAcceptedSnapshot())) {
            throw new IllegalArgumentException("Manifest discovery requires the original accepted publication");
        }
        var receipt = NativeDatasetReadReceiptCodec.encodeObject(original.datasetUri(), closure.manifest());
        request.setRetainedManifest(receipt).setMetadataBudgetBytes(metadataBudgetBytes);
        requireMode(request.build(), original, qualifiedOss);
    }

    /** Exact-scope requests never silently enter the ordinary, unversioned storage route. */
    public static void requireMode(DatasetScanPartitionsRequest request, AcceptedSourceSnapshot original) {
        requireMode(request, original, false);
    }

    @org.pangrova.common.api.annotation.Internal
    public static AcceptedSourceSnapshot requireQualifiedOssBlobMode(DatasetScanPartitionsRequest request) {
        var original = SourceSnapshotCodec.decode(request.getAcceptedSnapshot(), request.getCatalog());
        requireMode(request, original, true);
        return original;
    }

    private static void requireMode(DatasetScanPartitionsRequest request, AcceptedSourceSnapshot original,
            boolean qualifiedOss) {
        if (qualifiedOss != request.hasOriginalOssBlobOwner()
                || (qualifiedOss && !request.getUnknownFields().asMap().isEmpty())) {
            throw new IllegalArgumentException("Original OSS scan requires its private registered read owner");
        }
        if (qualifiedOss) {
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
}
