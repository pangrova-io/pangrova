package org.pangrova.worker.dataset;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.LanceBlobStageControlRequest;
import org.pangrova.protocol.v2.LanceBlobStageControlResult;
import org.pangrova.protocol.v2.RuntimeCommandResponse;

import static org.assertj.core.api.Assertions.assertThat;

class LanceBlobRetirementCacheTest {
    @Test
    void independentStagesCanProceedWhileOriginalRetirementReceiptsAwaitAcknowledgement() {
        var cache = new LanceBlobRetirementCache();
        var first = request(0);
        var second = request(1);
        byte[] firstReceipt = retain(cache, first);
        assertThat(cache.canPrepare(second.getInvocationId())).isTrue();
        byte[] secondReceipt = retain(cache, second);
        assertThat(cache.canPrepare(first.getInvocationId())).isFalse();
        assertThat(cache.replay(first)).hasValueSatisfying(bytes -> assertThat(bytes).isEqualTo(firstReceipt));
        assertThat(cache.replay(second)).hasValueSatisfying(bytes -> assertThat(bytes).isEqualTo(secondReceipt));
        assertThat(cache.acknowledge(ack(first))).isTrue();
        assertThat(cache.acknowledge(ack(first))).isFalse();
        assertThat(cache.replay(second)).hasValueSatisfying(bytes -> assertThat(bytes).isEqualTo(secondReceipt));
        assertThat(cache.acknowledge(ack(second))).isTrue();
    }

    @Test
    void fullCacheBackpressuresWithoutDroppingAnyUnacknowledgedOriginalReceipt() {
        var cache = new LanceBlobRetirementCache();
        for (int i = 0; i < LanceBlobRetirementCache.MAX_RETAINED; i++) {
            var original = request(i);
            assertThat(cache.canPrepare(original.getInvocationId())).isTrue();
            retain(cache, original);
        }
        var next = request(LanceBlobRetirementCache.MAX_RETAINED);
        assertThat(cache.canPrepare(next.getInvocationId())).isFalse();
        for (int i = 0; i < LanceBlobRetirementCache.MAX_RETAINED; i++) {
            assertThat(cache.replay(request(i))).isPresent();
        }
        assertThat(cache.acknowledge(ack(request(0)))).isTrue();
        assertThat(cache.canPrepare(next.getInvocationId())).isTrue();
        retain(cache, next);
        assertThat(cache.replay(request(1))).isPresent();
        assertThat(cache.replay(next)).isPresent();
    }

    private static LanceBlobStageControlRequest request(int ordinal) {
        return LanceBlobStageControlRequest.newBuilder()
                .setInvocationId("stage-" + ordinal).setExecutionId("execution-" + ordinal)
                .setRequestSha256(ByteString.copyFromUtf8("digest-" + ordinal))
                .setPublicationIntentSha256(ByteString.copyFromUtf8("intent-" + ordinal)).build();
    }

    private static LanceBlobStageControlResult retired(LanceBlobStageControlRequest request) {
        return LanceBlobStageControlResult.newBuilder().setInvocationId(request.getInvocationId())
                .setRequestSha256(request.getRequestSha256())
                .setState(LanceBlobStageControlResult.State.RETIRED).build();
    }

    private static byte[] retain(LanceBlobRetirementCache cache, LanceBlobStageControlRequest request) {
        var result = retired(request);
        byte[] response = RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(Any.pack(result))
                .build().toByteArray();
        cache.retain(request, response, ProtocolChecksums.sha256(result.toByteArray()).getDigest());
        return response;
    }

    private static LanceBlobStageControlRequest ack(LanceBlobStageControlRequest request) {
        return request.toBuilder().setRetirementResponseSha256(
                ProtocolChecksums.sha256(retired(request).toByteArray()).getDigest()).build();
    }
}
