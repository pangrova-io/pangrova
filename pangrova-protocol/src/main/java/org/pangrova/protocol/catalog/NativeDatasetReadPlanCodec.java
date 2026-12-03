package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.ObjectRequirement;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.Requirements;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadRequest;
import org.pangrova.protocol.v2.DatasetPlanPartitionReadResult;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

/** Same retained partition identity for authenticated metadata planning and selected hydration. */
public final class NativeDatasetReadPlanCodec {
    public static final long MAX_METADATA_BYTES = 64L * 1024 * 1024;
    private static final int MAX_PROJECTION = 256;
    private static final int MAX_COLUMN_BYTES = 8192;

    private NativeDatasetReadPlanCodec() {}

    /** The Worker receives one accepted manifest only; physical requirements come from the SDK. */
    public static AcceptedSourceSnapshot requireRequest(DatasetPlanPartitionReadRequest request) {
        if (!request.getUnknownFields().asMap().isEmpty() || !request.hasManifestPartition()
                || request.getDeadlineEpochMs() <= 0 || request.getMetadataBudgetBytes() <= 0
                || request.getMetadataBudgetBytes() > MAX_METADATA_BYTES) {
            throw new IllegalArgumentException("Invalid bounded retained partition planning request");
        }
        requireProjection(request.getPhysicalProjectionList());
        var partition = request.getManifestPartition();
        var source = SourceSnapshotCodec.decode(partition.getAcceptedSnapshot(), request.getCatalog());
        var original = NativeDatasetReadReceiptCodec.decodeOriginalSelection(partition);
        if (!request.getSecurity().getTenantId().equals(source.tenant())
                || !source.datasetUri().startsWith("s3://") || !original.objects().isEmpty()
                || source.manifestSize() > request.getMetadataBudgetBytes()) {
            throw new IllegalArgumentException("Read plan requires its exact original manifest-only selection");
        }
        return source;
    }

    private static void requireProjection(List<String> columns) {
        if (columns.isEmpty() || columns.size() > MAX_PROJECTION) {
            throw new IllegalArgumentException("Read plan requires a bounded physical projection");
        }
        var unique = new HashSet<String>();
        int bytes = 0;
        for (var column : columns) {
            int length = column.getBytes(StandardCharsets.UTF_8).length;
            if (length == 0 || length > MAX_COLUMN_BYTES || !unique.add(column)) {
                throw new IllegalArgumentException("Invalid read plan physical column");
            }
            bytes = Math.addExact(bytes, length);
            if (bytes > SourceExactClosureAuthority.MAX_SELECTED_PATH_BYTES) {
                throw new IllegalArgumentException("Read plan projection exceeds its byte bound");
            }
        }
    }

    /** Decode actual SDK-selected requirements without constructing original provider receipts. */
    public static Requirements decode(DatasetPlanPartitionReadRequest request, RuntimeCommandResponse response) {
        var source = requireRequest(request);
        try {
            if (!response.getSuccess()) {
                throw new IllegalArgumentException("Native read planning did not succeed");
            }
            var result = response.getPayload().unpack(DatasetPlanPartitionReadResult.class);
            if (!result.getUnknownFields().asMap().isEmpty() || !result.getSdkJoined()
                    || !result.getManifestPartition().equals(request.getManifestPartition())
                    || !result.getPhysicalProjectionList().equals(request.getPhysicalProjectionList())
                    || result.getObjectsCount() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
                throw new IllegalArgumentException("Native requirements differ from the original read plan");
            }
            return requirements(source, result);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed Native partition requirements", malformed);
        }
    }

    /** The second original-authority read must preserve the exact manifest and complete original seal. */
    public static void requireSameCompleteSeal(ScanPartitionDetail manifestOnly, ScanPartitionDetail selected) {
        var before = manifestOnly.getExactReadReceipts();
        var after = selected.getExactReadReceipts();
        if (!manifestOnly.getAcceptedSnapshot().equals(selected.getAcceptedSnapshot())
                || !before.getManifest().equals(after.getManifest())
                || before.getCompleteDataObjects() != after.getCompleteDataObjects()
                || !before.getCompleteMembershipSha256().equals(after.getCompleteMembershipSha256())) {
            throw new IllegalArgumentException("Original source seal changed during read planning");
        }
    }

    private static Requirements requirements(AcceptedSourceSnapshot source, DatasetPlanPartitionReadResult result) {
        var objects = new ArrayList<ObjectRequirement>(result.getObjectsCount());
        String previous = null;
        for (var member : result.getObjectsList()) {
            String path = member.getRelativePath();
            if (!member.getUnknownFields().asMap().isEmpty() || (previous != null && previous.compareTo(path) >= 0)
                    || (member.hasExpectedSizeBytes() && member.getExpectedSizeBytes() < 0)
                    || path.equals(source.manifestRelativePath())) {
                throw new IllegalArgumentException("Native selected requirements repeat or differ from their plan");
            }
            long expectedSize = member.hasExpectedSizeBytes() ? member.getExpectedSizeBytes() : -1;
            objects.add(new ObjectRequirement(path, expectedSize));
            previous = path;
        }
        var partition = result.getManifestPartition();
        return new Requirements(SourceRetentionIdentity.from(source), partition.getPartitionId(),
                partition.getPhysicalRows(), objects);
    }
}
