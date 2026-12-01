package org.pangrova.filesystem.api.object;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExactObjectRangeTransferTest {
    private static final long SIZE = 100L * 1024 * 1024 * 1024;
    private static final ExactObjectRevision REVISION = new ExactObjectRevision(StorageType.S3,
            "a".repeat(64), "objects/file", "original", SIZE);

    @Test
    void reusesOneBoundedWindowAndTransfersCompleteLargeOffsetInterval() throws IOException {
        var offsets = new ArrayList<Long>();
        var sizes = new ArrayList<Integer>();
        var retained = new AtomicReference<ByteBuffer>();
        long offset = SIZE - 7;
        var sink = new ObservedSink();
        long copied = ExactObjectRangeTransfer.copyTo(REVISION, offset, 7, 3, (start, length, window) -> {
            offsets.add(start);
            sizes.add(length);
            if (retained.get() != null) assertThat(window).isSameAs(retained.get());
            retained.set(window);
            assertThat(window.capacity()).isEqualTo(3);
            for (int i = 0; i < length; i++) window.put((byte) (start + i - offset));
        }, sink, () -> {});
        assertThat(copied).isEqualTo(7);
        assertThat(offsets).containsExactly(offset, offset + 3, offset + 6);
        assertThat(sizes).containsExactly(3, 3, 1);
        assertThat(sink.toByteArray()).containsExactly(0, 1, 2, 3, 4, 5, 6);
        assertThat(sink.closes).hasValue(0);
        assertThat(sink.flushes).hasValue(0);
    }

    @Test
    void validatesLongRangeAndWindowBeforeReadAndAllowsEmptyAtEnd() throws IOException {
        var checks = new AtomicInteger();
        ExactObjectRangeTransfer.RangeReader noRead = (start, length, window) -> {
            throw new AssertionError("No read is admitted");
        };
        var sink = new ObservedSink();
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, SIZE, 1, 1,
                noRead, sink, checks::incrementAndGet)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, 1, Long.MAX_VALUE, 1,
                noRead, sink, checks::incrementAndGet)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, -1, 0, 1,
                noRead, sink, checks::incrementAndGet)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, 0, 1,
                ExactObjectRangeTransfer.MAX_RANGE_BYTES + 1, noRead, sink, checks::incrementAndGet))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(checks).hasValue(0);
        assertThat(ExactObjectRangeTransfer.copyTo(REVISION, SIZE, 0, 1,
                noRead, sink, checks::incrementAndGet)).isZero();
        assertThat(checks).hasValue(1);
        assertThat(sink.size()).isZero();
        assertThat(sink.closes).hasValue(0);
    }

    @Test
    void incompleteReadNeverReachesBorrowedSink() {
        var reads = new AtomicInteger();
        var sink = new ObservedSink();
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, 0, 9, 3,
                (start, length, buffer) -> {
                    reads.incrementAndGet();
                    buffer.put((byte) 7);
                }, sink, () -> {})).isInstanceOf(IOException.class).hasMessageContaining("bounded window");
        assertThat(reads).hasValue(1);
        assertThat(sink.size()).isZero();
    }

    @Test
    void failedOrCancelledSinkStopsWithoutReopeningOrClosing() {
        var reads = new AtomicInteger();
        var sink = new OutputStream() {
            @Override public void write(int value) { throw new AssertionError("Expected window write"); }
            @Override public void write(byte[] bytes, int offset, int length) throws IOException {
                throw new IOException("Borrowed consumer failed");
            }
            @Override public void close() { throw new AssertionError("Borrowed sink must not close"); }
            @Override public void flush() { throw new AssertionError("Borrowed sink must not flush"); }
        };
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, 0, 9, 3,
                (start, length, buffer) -> {
                    reads.incrementAndGet();
                    buffer.put(new byte[length]);
                }, sink, () -> {})).isInstanceOf(IOException.class).hasMessageContaining("consumer failed");
        assertThat(reads).hasValue(1);
        var cancelled = new AtomicBoolean();
        var completed = new ArrayList<Integer>();
        var stoppingSink = new OutputStream() {
            @Override public void write(int value) { throw new AssertionError("Expected window write"); }
            @Override public void write(byte[] bytes, int offset, int length) {
                completed.add(length);
                cancelled.set(true);
            }
        };
        reads.set(0);
        assertThatThrownBy(() -> ExactObjectRangeTransfer.copyTo(REVISION, 0, 9, 3,
                (start, length, buffer) -> {
                    reads.incrementAndGet();
                    buffer.put(new byte[length]);
                }, stoppingSink, () -> {
                    if (cancelled.get()) throw new IllegalStateException("Cancelled");
                })).isInstanceOf(IllegalStateException.class).hasMessage("Cancelled");
        assertThat(reads).hasValue(1);
        assertThat(completed).containsExactly(3);
    }

    @Test
    void blockedConsumerPreventsAnyFurtherWindowFromOpening() throws Exception {
        var reads = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var sink = new OutputStream() {
            @Override public void write(int value) { throw new AssertionError("Expected window write"); }
            @Override public void write(byte[] bytes, int offset, int length) throws IOException {
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) throw new IOException("Consumer wait exceeded");
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Consumer interrupted", failure);
                }
            }
        };
        var pool = Executors.newSingleThreadExecutor();
        try {
            var result = pool.submit(() -> ExactObjectRangeTransfer.copyTo(REVISION, 0, 9, 3,
                    (start, length, buffer) -> {
                        reads.incrementAndGet();
                        buffer.put(new byte[length]);
                    }, sink, () -> {}));
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(reads).hasValue(1);
            release.countDown();
            assertThat(result.get(5, TimeUnit.SECONDS)).isEqualTo(9L);
            assertThat(reads).hasValue(3);
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    private static final class ObservedSink extends ByteArrayOutputStream {
        private final AtomicInteger closes = new AtomicInteger();
        private final AtomicInteger flushes = new AtomicInteger();

        @Override public void close() { closes.incrementAndGet(); }
        @Override public void flush() { flushes.incrementAndGet(); }
    }
}
