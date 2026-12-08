package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.LanceBlobReadResult;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetainedBlobTransferTest {
    private static final byte[] PAYLOAD = {0, 1, 2, 3, 4, 5, 6};

    @Test
    void transfersJoinedPagesInOrderAndSupportsExactTailAndEof() throws Exception {
        var ranges = new ArrayList<String>();
        var sink = new ByteArrayOutputStream();
        var reader = (RetainedBlobTransfer.RangeReader) (offset, length) -> {
            ranges.add(offset + ":" + length);
            return page(offset, length);
        };
        assertThat(RetainedBlobTransfer.copy(PAYLOAD.length, 0, PAYLOAD.length, 3, reader, sink))
                .isEqualTo(PAYLOAD.length);
        assertThat(sink.toByteArray()).isEqualTo(PAYLOAD);
        assertThat(ranges).containsExactly("0:3", "3:3", "6:1");
        ranges.clear();
        sink.reset();
        assertThat(RetainedBlobTransfer.copy(PAYLOAD.length, 4, 2, 3, reader, sink)).isEqualTo(2);
        assertThat(sink.toByteArray()).containsExactly(4, 5);
        assertThat(RetainedBlobTransfer.copy(PAYLOAD.length, PAYLOAD.length, 0, 3, reader, sink)).isZero();
        assertThat(ranges).containsExactly("4:2", "7:0");
    }

    @Test
    void sinkFailureStopsTheTransferWithoutRereadingAnAcknowledgedRange() {
        List<Long> starts = new ArrayList<>();
        var sink = new OutputStream() {
            @Override public void write(int value) throws IOException {
                throw new IOException("fixture consumer closed");
            }
        };
        assertThatThrownBy(() -> RetainedBlobTransfer.copy(PAYLOAD.length, 0, PAYLOAD.length, 2,
                (offset, length) -> {
                    starts.add(offset);
                    return page(offset, length);
                }, sink)).isInstanceOf(IOException.class);
        assertThat(starts).containsExactly(0L);
    }

    @Test
    void largePayloadUsesFixedPageWorkingSetRatherThanRetainingWholeMedia() throws Exception {
        int window = 64 * 1024;
        long total = 128L * 1024 * 1024;
        var bytes = ByteString.copyFrom(new byte[window]);
        var received = new AtomicLong();
        var requests = new AtomicLong();
        var sink = new OutputStream() {
            @Override public void write(int value) {
                received.incrementAndGet();
            }
            @Override public void write(byte[] data, int offset, int length) {
                received.addAndGet(length);
            }
        };
        long copied = RetainedBlobTransfer.copy(total, 0, total, window, (offset, length) -> {
            assertThat(offset).isEqualTo(received.get());
            assertThat(length).isEqualTo(window);
            requests.incrementAndGet();
            return LanceBlobReadResult.newBuilder().setSdkJoined(true).setBlobSize(total)
                    .setRangeOffset(offset).setData(bytes).setEof(offset + length == total).build();
        }, sink);
        assertThat(copied).isEqualTo(total);
        assertThat(received).hasValue(total);
        assertThat(requests).hasValue(total / window);
    }

    private static LanceBlobReadResult page(long offset, int length) {
        return LanceBlobReadResult.newBuilder().setSdkJoined(true).setBlobSize(PAYLOAD.length)
                .setRangeOffset(offset).setData(ByteString.copyFrom(PAYLOAD, (int) offset, length))
                .setEof(offset + length == PAYLOAD.length).build();
    }
}
