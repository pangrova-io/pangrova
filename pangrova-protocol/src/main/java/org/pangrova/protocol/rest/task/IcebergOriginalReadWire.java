package org.pangrova.protocol.rest.task;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.IcebergOriginalReadReply;
import org.pangrova.protocol.http.IcebergOriginalReadRequest;

import java.io.IOException;

/** One exact original Iceberg metadata point on the existing private task channel. */
@Internal
public final class IcebergOriginalReadWire {
    public static final int MAX_REQUEST_BYTES = 16 * 1024;
    public static final int MAX_REPLY_BYTES = 64 * 1024;
    private static final int MAX_PARENT = MAX_REPLY_BYTES - 128;

    private IcebergOriginalReadWire() {}

    public static IcebergOriginalReadRequest request(IcebergIssuedWrite original) {
        return require(IcebergOriginalReadRequest.newBuilder().setTaskId(original.taskId())
                .setOriginalSealSha256(ProtocolChecksums.sha256(original.canonicalSeal()).getDigest()).build());
    }

    /** Validate the bounded original task identity without selecting a caller-supplied source. */
    public static IcebergOriginalReadRequest require(IcebergOriginalReadRequest request) {
        if (request.getSerializedSize() > MAX_REQUEST_BYTES || request.getTaskId().isBlank()
                || request.getOriginalSealSha256().size() != 32 || !request.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Invalid original Iceberg task metadata request");
        }
        return request;
    }

    public static IcebergOriginalReadReply parentReply(IcebergOriginalReadRequest request,
            IcebergOriginalWriteParent parent) throws IOException {
        return IcebergOriginalReadReply.newBuilder()
                .setRequestSha256(ProtocolChecksums.sha256(require(request).toByteArray()).getDigest())
                .setParent(ByteString.copyFrom(CompactionStageFrames.write(parent, MAX_PARENT))).build();
    }

    /** Correlate and reopen the bounded exact parent from the response. */
    public static IcebergOriginalWriteParent decodeParent(IcebergOriginalReadRequest request,
            IcebergOriginalReadReply reply) throws IOException {
        if (reply.getSerializedSize() > MAX_REPLY_BYTES || !reply.getUnknownFields().asMap().isEmpty()
                || !ProtocolChecksums.sha256(require(request).toByteArray()).getDigest()
                        .equals(reply.getRequestSha256())
                || reply.getParent().isEmpty() || reply.getParent().size() > MAX_PARENT) {
            throw new IllegalArgumentException("Original Iceberg metadata reply differs from its task");
        }
        return CompactionStageFrames.read(reply.getParent().newInput(), MAX_PARENT, IcebergOriginalWriteParent.class);
    }
}
