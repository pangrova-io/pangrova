package org.pangrova.protocol.rest.task;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.IcebergCdcIssuedWrite;
import org.pangrova.protocol.catalog.IcebergCdcReadParent;
import org.pangrova.protocol.http.IcebergOriginalCdcPage;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.IcebergOriginalReadReply;
import org.pangrova.protocol.http.IcebergOriginalReadRequest;

import java.io.IOException;
import java.util.HexFormat;

/** One exact original Iceberg metadata point on the existing private task channel. */
@Internal
public final class IcebergOriginalReadWire {
    public static final int MAX_REQUEST_BYTES = 16 * 1024;
    public static final int MAX_REPLY_BYTES = 64 * 1024;
    private static final int MAX_PARENT = MAX_REPLY_BYTES - 128;
    public static final int MAX_CDC_REPLY_BYTES = 512 * 1024;
    private static final int MAX_CDC_PAGE = MAX_CDC_REPLY_BYTES - 128;

    private IcebergOriginalReadWire() {}

    public static IcebergOriginalReadRequest request(IcebergIssuedWrite original) {
        var request=IcebergOriginalReadRequest.newBuilder().setTaskId(original.taskId())
                .setOriginalSealSha256(ProtocolChecksums.sha256(original.canonicalSeal()).getDigest());
        if(original.identityPartitions().isPresent()) request.setIdentityPartitionAllocationSha256(
                ByteString.copyFrom(HexFormat.of().parseHex(original.allocationSha256())));
        return require(request.build());
    }

    public static IcebergOriginalReadRequest cdcParent(IcebergCdcIssuedWrite original) {
        return require(request(original.original()).toBuilder().setCdcParent(true).build());
    }

    public static IcebergOriginalReadRequest cdcMembers(IcebergCdcIssuedWrite original, String digest,
            int start, int limit) {
        return require(request(original.original()).toBuilder().setCdcMembers(IcebergOriginalCdcPage.newBuilder()
                .setParentMembershipSha256(ByteString.copyFrom(HexFormat.of().parseHex(digest)))
                .setStart(start).setLimit(limit)).build());
    }

    /** Validate the bounded original task identity without selecting a caller-supplied source. */
    public static IcebergOriginalReadRequest require(IcebergOriginalReadRequest request) {
        if (request.getSerializedSize() > MAX_REQUEST_BYTES || request.getTaskId().isBlank()
                || request.getOriginalSealSha256().size() != 32
                || request.hasIdentityPartitionAllocationSha256() && (request.getIdentityPartitionAllocationSha256().size()!=32
                    || request.getCdcOperationCase()!=IcebergOriginalReadRequest.CdcOperationCase.CDCOPERATION_NOT_SET)
                || !request.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Invalid original Iceberg task metadata request");
        }
        switch (request.getCdcOperationCase()) {
            case CDC_PARENT -> {
                if (!request.getCdcParent()) throw new IllegalArgumentException("Expected original CDC parent");
            }
            case CDC_MEMBERS -> requireCdcPage(request.getCdcMembers());
            case CDCOPERATION_NOT_SET -> { }
            default -> throw new IllegalArgumentException("Unknown original CDC read operation");
        }
        return request;
    }

    private static void requireCdcPage(IcebergOriginalCdcPage page) {
        if (!page.getUnknownFields().asMap().isEmpty() || page.getParentMembershipSha256().size() != 32
                || page.getStart() < 0 || page.getStart() >= IcebergCdcReadParent.MAX_MEMBERS
                || page.getLimit() <= 0 || page.getLimit() > IcebergCdcReadParent.PAGE_MEMBERS) {
            throw new IllegalArgumentException("Invalid original Iceberg CDC ordinal page");
        }
    }

    /** Encode only the original ordinary WRITE metadata point. */
    public static IcebergOriginalReadReply parentReply(IcebergOriginalReadRequest request,
            IcebergOriginalWriteParent parent) throws IOException {
        requireOrdinary(request);
        return IcebergOriginalReadReply.newBuilder()
                .setRequestSha256(ProtocolChecksums.sha256(require(request).toByteArray()).getDigest())
                .setParent(ByteString.copyFrom(CompactionStageFrames.write(parent, MAX_PARENT))).build();
    }

    /** Correlate and reopen the bounded exact parent from the response. */
    public static IcebergOriginalWriteParent decodeParent(IcebergOriginalReadRequest request,
            IcebergOriginalReadReply reply) throws IOException {
        requireOrdinary(request);
        if (!reply.getCdcParent().isEmpty() || !reply.getCdcMembers().isEmpty()
                || reply.getSerializedSize() > MAX_REPLY_BYTES || !reply.getUnknownFields().asMap().isEmpty()
                || !ProtocolChecksums.sha256(require(request).toByteArray()).getDigest()
                        .equals(reply.getRequestSha256())
                || reply.getParent().isEmpty() || reply.getParent().size() > MAX_PARENT) {
            throw new IllegalArgumentException("Original Iceberg metadata reply differs from its task");
        }
        return CompactionStageFrames.read(reply.getParent().newInput(), MAX_PARENT, IcebergOriginalWriteParent.class);
    }

    private static void requireOrdinary(IcebergOriginalReadRequest request) {
        if (require(request).getCdcOperationCase()
                != IcebergOriginalReadRequest.CdcOperationCase.CDCOPERATION_NOT_SET) {
            throw new IllegalArgumentException("Ordinary Iceberg metadata remains one original point");
        }
    }

    public static IcebergOriginalReadReply cdcParentReply(IcebergOriginalReadRequest request,
            IcebergCdcReadParent parent) throws IOException {
        if (!require(request).hasCdcParent()) throw new IllegalArgumentException("Expected original CDC parent");
        return cdcReply(request).setCdcParent(ByteString.copyFrom(
                CompactionStageFrames.write(parent, MAX_PARENT))).build();
    }

    public static IcebergOriginalReadReply cdcMembersReply(IcebergOriginalReadRequest request,
            IcebergCdcReadParent.Page page) throws IOException {
        requirePageReply(request, page);
        return cdcReply(request).setCdcMembers(ByteString.copyFrom(
                CompactionStageFrames.write(page, MAX_CDC_PAGE))).build();
    }

    private static IcebergOriginalReadReply.Builder cdcReply(IcebergOriginalReadRequest request) {
        return IcebergOriginalReadReply.newBuilder()
                .setRequestSha256(ProtocolChecksums.sha256(require(request).toByteArray()).getDigest());
    }

    /** Reopen the original correlated bounded CDC parent. */
    public static IcebergCdcReadParent decodeCdcParent(IcebergOriginalReadRequest request,
            IcebergOriginalReadReply reply) throws IOException {
        if (!require(request).hasCdcParent() || !reply.getCdcMembers().isEmpty() || reply.getCdcParent().isEmpty()
                || reply.getCdcParent().size() > MAX_PARENT) {
            throw new IllegalArgumentException("Original CDC parent reply differs");
        }
        requireCdcReply(request, reply);
        return CompactionStageFrames.read(reply.getCdcParent().newInput(), MAX_PARENT, IcebergCdcReadParent.class);
    }

    /** Reopen the exact corresponding server-owned ordinal page. */
    public static IcebergCdcReadParent.Page decodeCdcMembers(IcebergOriginalReadRequest request,
            IcebergOriginalReadReply reply) throws IOException {
        if (!require(request).hasCdcMembers() || !reply.getCdcParent().isEmpty() || reply.getCdcMembers().isEmpty()
                || reply.getCdcMembers().size() > MAX_CDC_PAGE) {
            throw new IllegalArgumentException("Original CDC member reply differs");
        }
        requireCdcReply(request, reply);
        var page = CompactionStageFrames.read(reply.getCdcMembers().newInput(), MAX_CDC_PAGE,
                IcebergCdcReadParent.Page.class);
        requirePageReply(request, page);
        return page;
    }

    private static void requireCdcReply(IcebergOriginalReadRequest request, IcebergOriginalReadReply reply) {
        if (!reply.getParent().isEmpty() || !reply.getUnknownFields().asMap().isEmpty()
                || reply.getSerializedSize() > MAX_CDC_REPLY_BYTES
                || !ProtocolChecksums.sha256(require(request).toByteArray()).getDigest()
                        .equals(reply.getRequestSha256())) {
            throw new IllegalArgumentException("Original CDC reply differs from its exact task");
        }
    }

    private static void requirePageReply(IcebergOriginalReadRequest request, IcebergCdcReadParent.Page page) {
        if (!require(request).hasCdcMembers() || page.start() != request.getCdcMembers().getStart()
                || page.members().size() != Math.min(request.getCdcMembers().getLimit(), page.total() - page.start())) {
            throw new IllegalArgumentException("Original CDC roster page differs from the requested ordinal");
        }
    }
}
