package org.pangrova.worker.file;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.pangrova.filesystem.api.object.FileStat;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FileTransferBoundedDeliveryTest {
    @Test
    void largeGeneratedBodyUsesBoundedChunks() throws IOException {
        long size = 2L * 1024 * 1024 * 1024;
        var transferred = new AtomicLong();
        try (var owner = new FileReadWatchdog(new ManualFileReadAlarm(), 1)) {
            var input = owner.open(generated(size), 2_000, () -> 1_000);
            FileSpaceFileResource.deliver(range(input, size), new OutputStream() {
                @Override public void write(int value) { throw new AssertionError("Expected bulk write"); }
                @Override public void write(byte[] bytes, int offset, int length) {
                    assertThat(length).isBetween(1, 64 * 1024);
                    transferred.addAndGet(length);
                }
            });
            assertThat(transferred.get()).isEqualTo(size);
            try (var next = owner.reserve()) {
                assertThat(next).isNotNull();
            }
        }
    }

    @Test
    void expiredProviderStillHoldsSlotWhileHttpWriterIsBlocked() throws Exception {
        var alarm = new ManualFileReadAlarm();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var executor = Executors.newSingleThreadExecutor();
        var now = new AtomicLong(1_000);
        try (var owner = new FileReadWatchdog(alarm, 1)) {
            var input = owner.open(generated(128 * 1024), 2_000, now::get);
            var delivery = executor.submit(() -> {
                FileSpaceFileResource.deliver(range(input, 128 * 1024), new OutputStream() {
                    @Override public void write(int value) { throw new AssertionError("Expected bulk write"); }
                    @Override public void write(byte[] bytes, int offset, int length) throws IOException {
                        entered.countDown();
                        try {
                            if (!release.await(5, TimeUnit.SECONDS)) throw new IOException("Writer stuck");
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new IOException(failure);
                        }
                    }
                });
                return null;
            });
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            now.set(2_000);
            alarm.fire();
            assertThatThrownBy(owner::reserve).isInstanceOf(jakarta.ws.rs.ServiceUnavailableException.class);
            release.countDown();
            assertThatThrownBy(() -> delivery.get(5, TimeUnit.SECONDS)).hasRootCauseMessage(
                    "File delivery authorization expired");
            try (var next = owner.reserve()) {
                assertThat(next).isNotNull();
            }
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void failedProviderCleanupDoesNotRecycleUnprovenCapacity() throws IOException {
        var owner = new FileReadWatchdog(new ManualFileReadAlarm(), 1);
        var input = owner.open(new InputStream() {
            @Override public int read() { return 0; }
            @Override public void close() throws IOException { throw new IOException("Close unconfirmed"); }
        }, 2_000, () -> 1_000);
        assertThatThrownBy(input::close).hasMessage("Close unconfirmed");
        assertThatThrownBy(owner::reserve).isInstanceOf(jakarta.ws.rs.ServiceUnavailableException.class);
        assertThatThrownBy(owner::close).hasRootCauseMessage("Close unconfirmed");
    }

    private static InputStream generated(long size) {
        return new InputStream() {
            private long remaining = size;
            @Override public int read() {
                if (remaining == 0) return -1;
                remaining--;
                return 0;
            }
            @Override public int read(byte[] bytes, int offset, int length) {
                if (remaining == 0) return -1;
                int count = (int) Math.min(remaining, length);
                remaining -= count;
                return count;
            }
        };
    }

    private static FileSpaceFileResource.RangeRead range(InputStream input, long size) {
        return new FileSpaceFileResource.RangeRead(new FileStat("file", size, Instant.EPOCH,
                "etag", "application/octet-stream", "version", null), input, false, size, 0);
    }
}
