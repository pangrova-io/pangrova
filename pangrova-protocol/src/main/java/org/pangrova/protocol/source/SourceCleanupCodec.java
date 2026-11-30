package org.pangrova.protocol.source;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.CleanupSourceObjectsRequest;
import org.pangrova.protocol.v2.SourceExactCleanupReceipt;

import java.util.ArrayList;
import java.util.HexFormat;

/** Pure canonical wire codec for original winner-sidecar typed retirement receipts. */
public final class SourceCleanupCodec {
    private SourceCleanupCodec() {}

    /** Attach the durable typed proof without changing the legacy Native object hash. */
    public static void attachExact(SourceCleanupBatch batch,
            CleanupSourceObjectsRequest.Builder request) {
        if (batch.exactRevisionScopeSha256().isEmpty()) return;
        var hex = HexFormat.of();
        request.setExactRevisionScopeSha256(ByteString.copyFrom(hex.parseHex(batch.exactRevisionScopeSha256())))
                .setExactReceiptSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(hex.parseHex(batch.exactReceiptSha256()))));
        for (int i = 0; i < batch.objects().size(); i++) {
            request.addExactRevisions(SourceExactCleanupReceipt.newBuilder()
                    .setRevision(ObjectRevisionCodec.encode(batch.exactRevisions().get(i)))
                    .setWinnerSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                            .setDigest(ByteString.copyFrom(
                                    hex.parseHex(batch.objects().get(i).winnerChecksumSha256())))));
        }
    }

    /** All typed fields are additive; partial typed evidence must not fall back to legacy cleanup. */
    public static boolean isTyped(CleanupSourceObjectsRequest request) {
        return !request.getExactRevisionScopeSha256().isEmpty() || request.getExactRevisionsCount() != 0
                || request.hasExactReceiptSha256();
    }

    /** Validates the exact durable typed cleanup batch independently of current storage credentials. */
    public static SourceCleanupBatch decodeExact(CleanupSourceObjectsRequest request) {
        if (request.getExactRevisionScopeSha256().size() != 32
                || request.getObjectsCount() != request.getExactRevisionsCount()
                || request.getObjectsCount() > SourceCleanupBatch.MAX_EXACT_OBJECTS
                || !request.hasExactReceiptSha256() || !request.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Incomplete original typed source cleanup receipt");
        }
        var scope = HexFormat.of().formatHex(request.getExactRevisionScopeSha256().toByteArray());
        var objects = new ArrayList<SourceObjectPage.ObjectReference>();
        var revisions = new ArrayList<org.pangrova.common.file.ExactObjectRevision>();
        for (int i = 0; i < request.getObjectsCount(); i++) {
            var object = request.getObjects(i);
            var exact = request.getExactRevisions(i);
            if (object.getPurpose() != org.pangrova.protocol.v2.SourceObjectPurpose.SOURCE_OBJECT_PURPOSE_WINNER_SIDECAR
                    || !object.getUnknownFields().asMap().isEmpty() || !exact.getUnknownFields().asMap().isEmpty()
                    || !exact.hasRevision() || !exact.hasWinnerSha256()) {
                throw new IllegalArgumentException("Typed cleanup requires the exact winning sidecar only");
            }
            objects.add(new SourceObjectPage.ObjectReference(object.getRelativePath(), object.getSizeBytes(),
                    SourceObjectPurpose.WINNER_SIDECAR, object.getS3VersionId(), digest(exact.getWinnerSha256())));
            revisions.add(ObjectRevisionCodec.decode(exact.getRevision()));
        }
        digest(request.getObjectsSha256());
        return new SourceCleanupBatch(request.getExecutionId(), request.getCommitFingerprint(), request.getCleanupId(),
                request.getDatasetUri(), objects, request.getObjectsSha256().getDigest().toByteArray(),
                scope, revisions, digest(request.getExactReceiptSha256()));
    }

    private static String digest(Checksum checksum) {
        if (!checksum.getUnknownFields().asMap().isEmpty()
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != 32) {
            throw new IllegalArgumentException("Typed cleanup requires canonical SHA-256 receipts");
        }
        return HexFormat.of().formatHex(checksum.getDigest().toByteArray());
    }
}
