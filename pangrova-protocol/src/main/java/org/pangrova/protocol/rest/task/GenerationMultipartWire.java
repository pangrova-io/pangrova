package org.pangrova.protocol.rest.task;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.http.GenerationMultipartCall;
import org.pangrova.protocol.http.GenerationMultipartReply;

import java.security.MessageDigest;
import java.util.HexFormat;

/** Bounded, canonical, single-operation journal messages for the private Worker channel. */
public final class GenerationMultipartWire {
    public static final int MAX_BYTES = 64 * 1024;
    public static final String PATH = "/v1/task/generation-multipart";

    private GenerationMultipartWire() {}

    /** Require an explicit operation, ordinal and original Worker identity before dispatch. */
    public static GenerationMultipartCall parseCall(byte[] bytes) throws InvalidProtocolBufferException {
        requireBound(bytes);
        var call = GenerationMultipartCall.parseFrom(bytes);
        requireCanonical(bytes, call);
        if (!call.hasOrdinal() || !call.hasAttempt() || call.getAttempt().getTaskId().isBlank()
                || !call.getAttempt().hasWorkerExecutionIdentity()
                || call.getOperationCase() == GenerationMultipartCall.OperationCase.OPERATION_NOT_SET) {
            throw new IllegalArgumentException("Incomplete original multipart call");
        }
        return call;
    }

    /** Reject replies that do not acknowledge the exact bytes sent by this callback. */
    public static GenerationMultipartReply parseReply(byte[] bytes, byte[] request)
            throws InvalidProtocolBufferException {
        requireBound(bytes);
        var reply = GenerationMultipartReply.parseFrom(bytes);
        requireCanonical(bytes, reply);
        if (!reply.getCallSha256().equals(digest(request))
                || reply.getResultCase() == GenerationMultipartReply.ResultCase.RESULT_NOT_SET) {
            throw new IllegalArgumentException("Multipart reply differs from its original call");
        }
        return reply;
    }

    public static ByteString digest(byte[] bytes) {
        return ByteString.copyFrom(Sha256Digests.sha256().digest(bytes));
    }

    public static String sha256(ByteString digest) {
        if (digest.size() != 32) throw new IllegalArgumentException("Expected multipart SHA-256 evidence");
        return HexFormat.of().formatHex(digest.toByteArray());
    }

    private static void requireBound(byte[] bytes) {
        if (bytes.length == 0 || bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("Multipart control message exceeds bound");
        }
    }

    private static void requireCanonical(byte[] bytes, Message message) {
        if (!MessageDigest.isEqual(bytes, message.toByteArray())) {
            throw new IllegalArgumentException("Noncanonical multipart message");
        }
        requireKnown(message);
    }

    private static void requireKnown(Message message) {
        if (!message.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Unexpected multipart field");
        }
        for (var value : message.getAllFields().values()) {
            if (value instanceof Message child) requireKnown(child);
            if (value instanceof java.util.List<?> items) {
                for (var element : items) {
                    if (element instanceof Message child) requireKnown(child);
                }
            }
        }
    }
}
