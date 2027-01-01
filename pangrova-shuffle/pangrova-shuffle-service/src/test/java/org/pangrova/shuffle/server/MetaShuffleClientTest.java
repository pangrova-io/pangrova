package org.pangrova.shuffle.server;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.ShuffleCustodyReceipt;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaShuffleClientTest {
    private static final ByteString OPERATION = ByteString.copyFrom(new byte[16]);
    private static final ByteString DIGEST = ByteString.copyFrom(new byte[32]);

    @Test
    void missingReceiptAfterTimeoutCannotAuthorizeAnotherSubmission() {
        var sends = new AtomicInteger();
        var lookups = new AtomicInteger();
        var timeout = Status.DEADLINE_EXCEEDED.asRuntimeException();
        var missing = Status.ABORTED.asRuntimeException();
        assertThatThrownBy(() -> MetaShuffleClient.submitOnce(OPERATION, DIGEST, () -> {
            sends.incrementAndGet();
            throw timeout;
        }, () -> {
            lookups.incrementAndGet();
            throw missing;
        })).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("outcome unknown").hasCause(timeout).hasSuppressedException(missing);
        assertThat(sends.get()).isOne();
        assertThat(lookups.get()).isOne();
    }

    @Test
    void lostReplyReturnsTheOriginalReceipt() {
        var sends = new AtomicInteger();
        var receipt = ShuffleCustodyReceipt.newBuilder()
                .setOperationId(OPERATION).setIntentSha256(DIGEST).setCommittedRevision(1).build();
        assertThat(MetaShuffleClient.submitOnce(OPERATION, DIGEST, () -> {
            sends.incrementAndGet();
            throw Status.UNAVAILABLE.asRuntimeException();
        }, () -> receipt)).isSameAs(receipt);
        assertThat(sends.get()).isOne();
    }

    @Test
    void capacityRefusalIsDefinitive() {
        var refusal = Status.RESOURCE_EXHAUSTED.asRuntimeException();
        assertThatThrownBy(() -> MetaShuffleClient.submitOnce(OPERATION, DIGEST, () -> {
            throw refusal;
        }, () -> {
            throw new AssertionError("A capacity refusal must not trigger original lookup");
        })).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("capacity exhausted").hasCause(refusal);
    }
}
