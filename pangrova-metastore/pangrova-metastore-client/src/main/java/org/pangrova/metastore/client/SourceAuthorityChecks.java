package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationRequest;

import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;

/** Shared original source-authority response checks, not a metadata or permission cache. */
final class SourceAuthorityChecks {
    private static final byte[] ZERO_DIGEST = new byte[32];

    private SourceAuthorityChecks() {}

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

    static Instant requireCut(ReadRoute expected, ReadRoute actual, RaftLogId applied, boolean hasCellRevision,
            long cellRevision, AnchorInstant observedAt, Instant deadline) {
        Instant observed = CurrentAnchorReplyCodec.decodeInstant(observedAt);
        if (!actual.equals(expected) || !applied.hasTerm() || !applied.hasNodeId() || !applied.hasIndex()
                || applied.getIndex() == 0 || !hasCellRevision || cellRevision == 0
                || Long.compareUnsigned(cellRevision, applied.getIndex()) > 0
                || Long.compareUnsigned(applied.getIndex(), expected.getDirectoryRevision()) < 0
                || !observed.isBefore(deadline) || observed.isAfter(Instant.now())) {
            throw invalid("Wrong selected current source read cut");
        }
        return observed;
    }

    /** Exact current selected read cut without a single cell revision. */
    static Instant requireReadCut(ReadRoute expected, ReadRoute actual, RaftLogId applied,
            AnchorInstant observedAt, Instant deadline) {
        Instant observed = CurrentAnchorReplyCodec.decodeInstant(observedAt);
        if (!actual.equals(expected) || !applied.hasTerm() || !applied.hasNodeId() || !applied.hasIndex()
                || applied.getIndex() == 0
                || Long.compareUnsigned(applied.getIndex(), expected.getDirectoryRevision()) < 0
                || !observed.isBefore(deadline) || observed.isAfter(Instant.now())) {
            throw invalid("Wrong selected current source read cut");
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
