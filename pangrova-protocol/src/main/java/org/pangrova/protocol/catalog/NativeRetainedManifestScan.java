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
            AcceptedSourceClosure closure) {
        if (request.hasRetainedManifest() || request.getMetadataBudgetBytes() != 0
                || original.exactRevisionScopeSha256().isEmpty()
                || !SourceRetentionIdentity.from(original).equals(closure.publication())
                || !SourceSnapshotCodec.encode(original, request.getCatalog()).equals(request.getAcceptedSnapshot())) {
            throw new IllegalArgumentException("Manifest discovery requires the original accepted publication");
        }
        var receipt = NativeDatasetReadReceiptCodec.encodeObject(original.datasetUri(), closure.manifest());
        request.setRetainedManifest(receipt).setMetadataBudgetBytes(MAX_METADATA_BYTES);
        requireMode(request.build(), original);
    }

    /** Exact-scope requests never silently enter the ordinary, unversioned storage route. */
    public static void requireMode(DatasetScanPartitionsRequest request, AcceptedSourceSnapshot original) {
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
                || !original.datasetUri().startsWith("s3://")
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
    public static void requireResult(DatasetScanPartitionsRequest request, RuntimeCommandResponse response) {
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
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Native manifest discovery response is malformed", malformed);
        }
    }
}
