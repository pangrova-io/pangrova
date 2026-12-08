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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicBoolean;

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

    @Test
    void pullStreamRetainsOneRangeAndReleasesTheOriginalPermitOnEof() throws Exception {
        var ranges = new ArrayList<String>();
        var releases = new AtomicInteger();
        var reader = (RetainedBlobTransfer.RangeReader) (offset, length) -> {
            ranges.add(offset + ":" + length);
            return page(offset, length);
        };
        try (var stream = RetainedBlobTransfer.open(PAYLOAD.length, 0, PAYLOAD.length, 3, reader,
                () -> {}, releases::incrementAndGet)) {
            assertThat(ranges).isEmpty();
            assertThat(stream.available()).isZero();
            assertThat(stream.read(new byte[1], 0, 0)).isZero();
            assertThat(ranges).isEmpty();

            assertThat(stream.read()).isZero();
            assertThat(stream.available()).isEqualTo(2);
            byte[] target = new byte[8];
            assertThat(stream.read(target, 2, 6)).isEqualTo(2);
            assertThat(java.util.Arrays.copyOfRange(target, 2, 4)).containsExactly(1, 2);
            assertThat(ranges).containsExactly("0:3");
            assertThat(releases).hasValue(0);

            assertThat(stream.read(target, 0, target.length)).isEqualTo(3);
            assertThat(java.util.Arrays.copyOfRange(target, 0, 3)).containsExactly(3, 4, 5);
            assertThat(stream.read()).isEqualTo(6);
            assertThat(releases).hasValue(1);
            assertThat(stream.read()).isEqualTo(-1);
            assertThat(stream.read(target, 0, 0)).isZero();
            assertThat(ranges).containsExactly("0:3", "3:3", "6:1");
        }
        assertThat(releases).hasValue(1);
    }

    @Test
    void earlyCloseAndExplicitResumeDoNotReadUnconsumedRanges() throws Exception {
        var ranges = new ArrayList<String>();
        var releases = new AtomicInteger();
        var reader = (RetainedBlobTransfer.RangeReader) (offset, length) -> {
            ranges.add(offset + ":" + length);
            return page(offset, length);
        };
        var initial = RetainedBlobTransfer.open(PAYLOAD.length, 0, PAYLOAD.length, 3, reader,
                () -> {}, releases::incrementAndGet);
        assertThat(initial.read()).isZero();
        assertThat(initial.read()).isEqualTo(1);
        initial.close();
        assertThatThrownBy(initial::read).isInstanceOf(IOException.class);
        assertThat(ranges).containsExactly("0:3");
        assertThat(releases).hasValue(1);

        try (var resumed = RetainedBlobTransfer.open(PAYLOAD.length, 2, 5, 3, reader,
                () -> {}, releases::incrementAndGet)) {
            var sink = new ByteArrayOutputStream();
            assertThat(resumed.transferTo(sink)).isEqualTo(5);
            assertThat(sink.toByteArray()).containsExactly(2, 3, 4, 5, 6);
        }
        assertThat(ranges).containsExactly("0:3", "2:3", "5:2");
        assertThat(releases).hasValue(2);
    }

    @Test
    void cancellationAndRangeFailureReleaseThePermitWithoutAutomaticReplay() throws Exception {
        var cancelled = new AtomicBoolean();
        var releases = new AtomicInteger();
        var starts = new ArrayList<Long>();
        var stream = RetainedBlobTransfer.open(PAYLOAD.length, 0, PAYLOAD.length, 3, (offset, length) -> {
            starts.add(offset);
            return page(offset, length);
        }, () -> {
            if (cancelled.get()) throw new IllegalStateException("fixture owner closed");
        }, releases::incrementAndGet);
        assertThat(stream.read()).isZero();
        cancelled.set(true);
        assertThatThrownBy(stream::read).hasMessageContaining("fixture owner closed");
        assertThatThrownBy(stream::read).isInstanceOf(IOException.class);
        stream.close();
        assertThat(starts).containsExactly(0L);
        assertThat(releases).hasValue(1);

        try (var failed = RetainedBlobTransfer.open(PAYLOAD.length, 0, PAYLOAD.length, 3, (offset, length) -> {
            starts.add(offset);
            return page(offset, length).toBuilder().setSdkJoined(false).build();
        }, () -> {}, releases::incrementAndGet)) {
            assertThatThrownBy(failed::read).hasMessageContaining("Joined Blob page differs");
            assertThatThrownBy(failed::read).isInstanceOf(IOException.class);
        }
        assertThat(starts).containsExactly(0L, 0L);
        assertThat(releases).hasValue(2);
    }

    @Test
    void zeroExtentRequiresOneActualSdkEofAndNeverFetchesBeforeRead() throws Exception {
        var requests = new AtomicInteger();
        var releases = new AtomicInteger();
        try (var stream = RetainedBlobTransfer.open(PAYLOAD.length, PAYLOAD.length, 0, 3, (offset, length) -> {
            requests.incrementAndGet();
            assertThat(offset).isEqualTo(PAYLOAD.length);
            assertThat(length).isZero();
            return page(offset, length);
        }, () -> {}, releases::incrementAndGet)) {
            assertThat(requests).hasValue(0);
            assertThat(stream.read()).isEqualTo(-1);
            assertThat(stream.read()).isEqualTo(-1);
            assertThat(requests).hasValue(1);
        }
        assertThat(releases).hasValue(1);
    }

    @Test
    void closeJoinsTheEnteredRangeBeforeReleasingThePermit() throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var allow = new java.util.concurrent.CountDownLatch(1);
        var closing = new java.util.concurrent.CountDownLatch(1);
        var releases = new AtomicInteger();
        var stream = RetainedBlobTransfer.open(PAYLOAD.length, 0, PAYLOAD.length, 3, (offset, length) -> {
            entered.countDown();
            try {
                if (!allow.await(5, java.util.concurrent.TimeUnit.SECONDS)) {
                    throw new AssertionError("fixture timed out");
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(error);
            }
            return page(offset, length);
        }, () -> {}, releases::incrementAndGet);
        var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            var read = executor.submit(() -> stream.read());
            assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            var close = executor.submit(() -> {
                closing.countDown();
                stream.close();
                return null;
            });
            assertThat(closing.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(releases).hasValue(0);
            allow.countDown();
            assertThat(read.get(5, java.util.concurrent.TimeUnit.SECONDS)).isZero();
            close.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(releases).hasValue(1);
        } finally {
            allow.countDown();
            stream.close();
            executor.shutdownNow();
        }
        assertThat(releases).hasValue(1);
    }

    private static LanceBlobReadResult page(long offset, int length) {
        return LanceBlobReadResult.newBuilder().setSdkJoined(true).setBlobSize(PAYLOAD.length)
                .setRangeOffset(offset).setData(ByteString.copyFrom(PAYLOAD, (int) offset, length))
                .setEof(offset + length == PAYLOAD.length).build();
    }
}
