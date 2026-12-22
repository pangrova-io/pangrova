package org.pangrova.worker.dataset;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Bounded original retirement receipts are independent from the single active SDK resource.
 * The owning control service serializes all calls. Never evict an unacknowledged receipt to
 * admit another stage; the finite limit applies backpressure only if reconciliation stalls.
 */
final class LanceBlobRetirementCache {
    static final int MAX_RETAINED = 16;

    private final Map<String, Retired> receipts = new HashMap<>();

    private record Retired(LanceBlobStageControlRequest original, byte[] response, ByteString digest) {}

    boolean canPrepare(String invocationId) {
        return receipts.size() < MAX_RETAINED && !receipts.containsKey(invocationId);
    }

    void retain(LanceBlobStageControlRequest original, byte[] response, ByteString digest) {
        if (!canPrepare(original.getInvocationId())) {
            throw new IllegalStateException("Original Blob retirement cache had no admitted slot");
        }
        receipts.put(original.getInvocationId(), new Retired(original, response.clone(), digest));
    }

    Optional<byte[]> replay(LanceBlobStageControlRequest request) {
        var retired = receipts.get(request.getInvocationId());
        if (retired == null) return Optional.empty();
        NativeLanceStageControl.requireOriginal(retired.original(), request);
        return Optional.of(retired.response().clone());
    }

    boolean acknowledge(LanceBlobStageControlRequest request) {
        var retired = receipts.get(request.getInvocationId());
        if (retired == null) return false;
        NativeLanceStageControl.requireOriginal(retired.original(), request);
        if (!retired.digest().equals(request.getRetirementResponseSha256())) {
            throw new IllegalArgumentException("Blob retirement acknowledgement differs from original local receipt");
        }
        receipts.remove(request.getInvocationId());
        return true;
    }
}
