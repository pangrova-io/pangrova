package org.pangrova.protocol.rest.task;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonIssuedWrite;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.http.PaimonOriginalReadMarker;
import org.pangrova.protocol.http.PaimonOriginalReadMember;
import org.pangrova.protocol.http.PaimonOriginalReadMembers;
import org.pangrova.protocol.http.PaimonOriginalReadPage;
import org.pangrova.protocol.http.PaimonOriginalReadReply;
import org.pangrova.protocol.http.PaimonOriginalReadRequest;

import java.io.IOException;
import java.util.HexFormat;
import java.util.List;

/** Bounded exact task read messages. All read authority remains in the original durable SDK owner. */
@Internal
public final class PaimonOriginalReadWire {
    public static final int MAX_REQUEST_BYTES = 16 * 1024;
    public static final int MAX_REPLY_BYTES = CompactionStageFrames.MAX_REPLY_BYTES;
    public static final int MAX_PAGE = 256;
    private static final int MAX_PARENT = MAX_REPLY_BYTES - 128;

    private PaimonOriginalReadWire() {}

    private static PaimonOriginalReadRequest.Builder request(PaimonIssuedWrite original) {
        return PaimonOriginalReadRequest.newBuilder().setTaskId(original.taskId())
                .setOriginalSealSha256(ProtocolChecksums.sha256(original.canonicalSeal()).getDigest());
    }

    public static PaimonOriginalReadRequest active(PaimonIssuedWrite original) {
        return request(original).setActive(PaimonOriginalReadMarker.getDefaultInstance()).build();
    }

    public static PaimonOriginalReadRequest parent(PaimonIssuedWrite original) {
        return request(original).setParent(PaimonOriginalReadMarker.getDefaultInstance()).build();
    }

    public static PaimonOriginalReadRequest members(PaimonIssuedWrite original, long start, int limit) {
        return require(request(original).setMembers(PaimonOriginalReadPage.newBuilder().setStart(start)
                .setLimit(limit)).build());
    }

    /** Validate the original task identity and operation-specific bounds before any host read. */
    public static PaimonOriginalReadRequest require(PaimonOriginalReadRequest request) {
        if (request.getSerializedSize() > MAX_REQUEST_BYTES || request.getTaskId().isBlank()
                || request.getOriginalSealSha256().size() != 32 || !request.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Invalid original Paimon task read request");
        }
        boolean valid = switch (request.getOperationCase()) {
            case ACTIVE -> request.getActive().getUnknownFields().asMap().isEmpty();
            case PARENT -> request.getParent().getUnknownFields().asMap().isEmpty();
            case MEMBERS -> request.getMembers().getUnknownFields().asMap().isEmpty()
                    && request.getMembers().getStart() >= 0 && request.getMembers().getLimit() > 0
                    && request.getMembers().getLimit() <= MAX_PAGE;
            default -> false;
        };
        if (!valid) throw new IllegalArgumentException("Missing bounded original Paimon operation");
        return request;
    }

    private static PaimonOriginalReadReply.Builder reply(PaimonOriginalReadRequest request) {
        return PaimonOriginalReadReply.newBuilder().setRequestSha256(
                ProtocolChecksums.sha256(require(request).toByteArray()).getDigest());
    }

    public static PaimonOriginalReadReply activeReply(PaimonOriginalReadRequest request) {
        if (!request.hasActive()) throw new IllegalArgumentException("Expected original active check");
        return reply(request).setActive(true).build();
    }

    public static PaimonOriginalReadReply parentReply(PaimonOriginalReadRequest request, PaimonAcceptedRequest parent)
            throws IOException {
        if (!request.hasParent()) throw new IllegalArgumentException("Expected original parent read");
        return reply(request).setParent(ByteString.copyFrom(CompactionStageFrames.write(parent, MAX_PARENT))).build();
    }

    /** Carry exactly the admitted bounded membership page from the original read owner. */
    public static PaimonOriginalReadReply membersReply(PaimonOriginalReadRequest request,
            List<CatalogObjectMembership.Receipt> records) {
        if (!request.hasMembers() || records.size() > request.getMembers().getLimit()) {
            throw new IllegalArgumentException("Original membership exceeds its bounded page");
        }
        var page = PaimonOriginalReadMembers.newBuilder();
        for (var record : records) {
            page.addMembers(PaimonOriginalReadMember.newBuilder().setNamespaceId(record.namespaceId())
                    .setUri(record.uri()).setImmutableVersion(record.version()).setByteLength(record.bytes())
                    .setContentSha256(ByteString.copyFrom(HexFormat.of().parseHex(record.sha256()))));
        }
        return requireReply(request, reply(request).setMembers(page).build());
    }

    /** Correlate one bounded typed result with the exact original operation. */
    public static PaimonOriginalReadReply requireReply(PaimonOriginalReadRequest request,
            PaimonOriginalReadReply response) {
        if (response.getSerializedSize() > MAX_REPLY_BYTES || !response.getUnknownFields().asMap().isEmpty()
                || !reply(request).getRequestSha256().equals(response.getRequestSha256())) {
            throw new IllegalArgumentException("Original Paimon response differs from request");
        }
        boolean valid = switch (request.getOperationCase()) {
            case ACTIVE -> response.hasActive() && response.getActive();
            case PARENT -> response.hasParent() && response.getParent().size() > 0
                    && response.getParent().size() <= MAX_PARENT;
            case MEMBERS -> response.hasMembers() && response.getMembers().getUnknownFields().asMap().isEmpty()
                    && response.getMembers().getMembersCount() <= request.getMembers().getLimit();
            default -> false;
        };
        if (!valid) throw new IllegalArgumentException("Unexpected original Paimon read response");
        return response;
    }

    public static PaimonAcceptedRequest decodeParent(PaimonOriginalReadRequest request,
            PaimonOriginalReadReply response) throws IOException {
        return CompactionStageFrames.read(requireReply(request, response).getParent().newInput(),
                MAX_PARENT, PaimonAcceptedRequest.class);
    }

    /** Reconstruct the existing exact immutable member contract, never a provider authority. */
    public static List<CatalogObjectMembership.Receipt> decodeMembers(PaimonOriginalReadRequest request,
            PaimonOriginalReadReply response) {
        return requireReply(request, response).getMembers().getMembersList().stream().map(value -> {
            if (!value.getUnknownFields().asMap().isEmpty() || value.getContentSha256().size() != 32) {
                throw new IllegalArgumentException("Malformed original Paimon member");
            }
            return new CatalogObjectMembership.Receipt(value.getNamespaceId(), value.getUri(),
                    value.getImmutableVersion(), value.getByteLength(),
                    HexFormat.of().formatHex(value.getContentSha256().toByteArray()));
        }).toList();
    }
}
