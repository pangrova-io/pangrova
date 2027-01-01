package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceAuthorityResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityMissing;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationResponse;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.concurrent.TimeUnit;

/** Shared generated source-authority methods, original identity and response checks. */
final class SourceAuthorityChecks {
    private static final byte[] ZERO_DIGEST = new byte[32];

    private SourceAuthorityChecks() {}

    static MethodDescriptor<SourceAuthorityMutationRequest, SourceAuthorityMutationResponse> mutationMethod(
            int maxResponseBytes) {
        return MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getMutateSourceAuthorityMethod(),
                SourceAuthorityMutationResponse.parser(), maxResponseBytes);
    }

    static MethodDescriptor<ResolveSourceAuthorityRequest, ResolveSourceAuthorityResponse> resolutionMethod(
            int maxResponseBytes) {
        return MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getResolveSourceAuthorityMethod(),
                ResolveSourceAuthorityResponse.parser(), maxResponseBytes);
    }

    static boolean unknownAck(Status.Code code) {
        return switch (code) {
            // RESOURCE_EXHAUSTED can also come from the client's inbound frame
            // limit after the mutation has reached the authority.
            case UNKNOWN, DEADLINE_EXCEEDED, UNAVAILABLE, ABORTED, CANCELLED, INTERNAL, RESOURCE_EXHAUSTED -> true;
            default -> false;
        };
    }

    /** A status read within a mutation may only spend the remaining caller budget. */
    static Instant statusDeadline(Instant originalDeadline, MetaCallDeadline workflow) {
        var now = Instant.now();
        long nanos = Math.min(TimeUnit.SECONDS.toNanos(2), workflow.remainingNanos());
        var deadline = now.plusNanos(nanos);
        return deadline.isAfter(originalDeadline) ? originalDeadline : deadline;
    }

    static SourceAuthorityMutationRequest.Builder original(ReadRoute route, ByteString operationId,
            ByteString intentSha256, Instant deadline) {
        return SourceAuthorityMutationRequest.newBuilder().setRoute(route).setOperationId(operationId)
                .setIntentSha256(intentSha256).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
    }

    static byte[] copyDigest(byte[] value, String label) {
        requireDigestSize(value, label);
        byte[] digest = value.clone();
        rejectZeroDigest(digest, label);
        return digest;
    }

    static void requireNonzeroDigest(byte[] value, String label) {
        requireDigestSize(value, label);
        rejectZeroDigest(value, label);
    }

    private static void requireDigestSize(byte[] value, String label) {
        if (value == null || value.length != ZERO_DIGEST.length) {
            throw new IllegalArgumentException("Invalid " + label);
        }
    }

    private static void rejectZeroDigest(byte[] value, String label) {
        if (MessageDigest.isEqual(value, ZERO_DIGEST)) throw new IllegalArgumentException("Zero " + label);
    }

    /** Source versions are positive signed longs. A new publication may start at base zero. */
    static boolean nextRevision(long base, long actual) {
        // Subtract only after checking the sign. Neither operand can wrap at Long.MAX_VALUE.
        return actual > 0 && actual - 1 == base;
    }

    static boolean digestMatches(String expected, ByteString actual) {
        return actual.size() == 32 && MessageDigest.isEqual(SourceCatalogIntentCodec.digestBytes(expected),
                actual.toByteArray());
    }

    static void requireReceipt(SourceAuthorityMutationRequest original, SourceAuthorityMutationReceipt receipt) {
        if (!receipt.getOperationId().equals(original.getOperationId())
                || !receipt.getIntentSha256().equals(original.getIntentSha256())
                || !receipt.hasOriginalDeadline()
                || !receipt.getOriginalDeadline().equals(original.getAbsoluteDeadline())
                || !receipt.hasAppliedRevision() || receipt.getAppliedRevision() == 0) {
            throw invalid("Source receipt does not bind the original operation");
        }
    }

    static SourceAuthorityUnavailable.Reason requireReason(SourceAuthorityUnavailable value) {
        var reason = value.getReason();
        if (reason == SourceAuthorityUnavailable.Reason.REASON_UNSPECIFIED
                || reason == SourceAuthorityUnavailable.Reason.UNRECOGNIZED
                || reason == SourceAuthorityUnavailable.Reason.SQL_SESSION_ACTIVE_QUOTA) {
            throw invalid("Unknown source authority rejection");
        }
        return reason;
    }

    static SourceAuthorityMissing requireMissing(SourceAuthorityMutationRequest original, Instant statusDeadline,
            SourceAuthorityMissing missing) {
        if (!missing.getOperationId().equals(original.getOperationId())
                || !missing.getIntentSha256().equals(original.getIntentSha256())
                || !missing.hasApplied() || !missing.hasObservedAt()) {
            throw invalid("Wrong exact original source absence");
        }
        ReadObservationChecks.requireObservation(original.getRoute(), missing.getApplied(),
                missing.getObservedAt(), statusDeadline);
        return missing;
    }

    static String digest(ByteString value) {
        String hex = HexFormat.of().formatHex(value.toByteArray());
        SourceCatalogIntentCodec.digestBytes(hex);
        return hex;
    }

    static RuntimeException invalid(String message) {
        return Status.DATA_LOSS.withDescription(message).asRuntimeException();
    }
}
