package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.RaftLogId;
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
import java.time.DateTimeException;
import java.time.Instant;
import java.util.HexFormat;

/** Shared generated source-authority methods, original identity and response checks. */
final class SourceAuthorityChecks {
    private static final byte[] ZERO_DIGEST = new byte[32];

    private SourceAuthorityChecks() {}

    static MethodDescriptor<SourceAuthorityMutationRequest, SourceAuthorityMutationResponse> mutationMethod(
            int maxResponseBytes) {
        return MetaWireCodec.strict(SourceAuthorityServiceGrpc.getMutateSourceAuthorityMethod(),
                SourceAuthorityMutationResponse.parser(), maxResponseBytes);
    }

    static MethodDescriptor<ResolveSourceAuthorityRequest, ResolveSourceAuthorityResponse> resolutionMethod(
            int maxResponseBytes) {
        return MetaWireCodec.strict(SourceAuthorityServiceGrpc.getResolveSourceAuthorityMethod(),
                ResolveSourceAuthorityResponse.parser(), maxResponseBytes);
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
                || reason == SourceAuthorityUnavailable.Reason.UNRECOGNIZED) {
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
        requireObservation(original.getRoute(), missing.getApplied(), missing.getObservedAt(), statusDeadline);
        return missing;
    }

    static Instant requireCut(ReadRoute expected, ReadRoute actual, RaftLogId applied, boolean hasCellRevision,
            long cellRevision, AnchorInstant observedAt, Instant deadline) {
        if (!hasCellRevision || cellRevision == 0 || Long.compareUnsigned(cellRevision, applied.getIndex()) > 0) {
            throw invalid("Invalid selected source cell revision");
        }
        return requireReadCut(expected, actual, applied, observedAt, deadline);
    }

    /** Exact current selected read cut without a single cell revision. */
    static Instant requireReadCut(ReadRoute expected, ReadRoute actual, RaftLogId applied,
            AnchorInstant observedAt, Instant deadline) {
        if (!actual.equals(expected)) throw invalid("Changed selected source route");
        return requireObservation(expected, applied, observedAt, deadline);
    }

    static Instant requireObservation(ReadRoute route, RaftLogId applied, AnchorInstant observedAt, Instant deadline) {
        if (!applied.hasTerm() || !applied.hasNodeId() || !applied.hasIndex() || applied.getIndex() == 0
                || Long.compareUnsigned(applied.getIndex(), route.getDirectoryRevision()) < 0) {
            throw invalid("Wrong selected current source read cut");
        }
        Instant observed;
        try {
            observed = MetaWireCodec.decodeInstant(observedAt);
        } catch (IllegalArgumentException | DateTimeException malformed) {
            throw Status.DATA_LOSS.withDescription("Invalid source observation timestamp")
                    .withCause(malformed).asRuntimeException();
        }
        if (!observed.isBefore(deadline) || observed.isAfter(Instant.now())) {
            throw invalid("Source observation outside the read deadline");
        }
        return observed;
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
