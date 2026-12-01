package org.pangrova.filesystem.api.object;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExactObjectReadStreamTest {
    @Test
    void completesOnlyItsAdmittedWindowWithoutAnotherBodyRead() throws IOException {
        var body = new ObservedBody(new byte[]{1, 2, 3});
        try (var input = body.open(3)) {
            assertThat(input.read()).isEqualTo(1);
            byte[] buffer = new byte[128];
            assertThat(input.read(buffer, 1, buffer.length - 1)).isEqualTo(2);
            assertThat(buffer).startsWith((byte) 0, (byte) 2, (byte) 3);
            assertThat(body.largestRequest).hasValue(2);
            assertThat(input.read()).isEqualTo(-1);
            assertThat(input.read(buffer)).isEqualTo(-1);
            assertThat(body.reads).hasValue(2);
        }
        assertThat(body.closes).hasValue(1);
        assertThat(body.aborts).hasValue(0);
    }

    @Test
    void skipConsumesWithinTheSameWindowAndCannotRewind() throws IOException {
        var body = new ObservedBody(new byte[]{1, 2, 3});
        try (var input = body.open(3)) {
            assertThat(input.markSupported()).isFalse();
            assertThatThrownBy(input::reset).isInstanceOf(IOException.class);
            assertThat(input.skip(2)).isEqualTo(2);
            assertThat(input.read()).isEqualTo(3);
            assertThat(input.skip(1)).isZero();
        }
        assertThat(body.closes).hasValue(1);
        assertThat(body.aborts).hasValue(0);
    }

    @Test
    void emptyAdmittedBodyClosesWithoutRead() throws IOException {
        var body = new ObservedBody(new byte[0]);
        try (var input = body.open(0)) {
            assertThat(input.read(new byte[0])).isZero();
            assertThat(input.read()).isEqualTo(-1);
        }
        assertThat(body.reads).hasValue(0);
        assertThat(body.closes).hasValue(1);
    }

    @Test
    void partialCloseAbortsExactlyOnceWithoutDraining() throws IOException {
        var body = new ObservedBody(new byte[]{1, 2, 3});
        var input = body.open(3);
        assertThat(input.read()).isEqualTo(1);
        input.close();
        input.close();
        assertThatThrownBy(input::read).isInstanceOf(IOException.class).hasMessageContaining("closed");
        assertThat(body.reads).hasValue(1);
        assertThat(body.aborts).hasValue(1);
        assertThat(body.closes).hasValue(0);
    }

    @Test
    void ordinaryInterruptedBodyFailsAndAbortsImmediately() throws IOException {
        var body = new ObservedBody(new byte[]{1, 2});
        try (var input = body.open(3)) {
            assertThat(input.read(new byte[3])).isEqualTo(2);
            assertThatThrownBy(input::read).isInstanceOf(EOFException.class).hasMessageContaining("declared length");
            assertThat(body.aborts).hasValue(1);
        }
        assertThat(body.closes).hasValue(0);
        assertThat(body.aborts).hasValue(1);
    }

    @Test
    void noProgressFailsRatherThanLoopingAndReleasesOwnership() throws IOException {
        var aborts = new AtomicInteger();
        try (var input = new ExactObjectReadStream(new InputStream() {
            @Override public int read() { return -1; }
            @Override public int read(byte[] bytes, int offset, int count) { return 0; }
        }, aborts::incrementAndGet, 3)) {
            assertThatThrownBy(input::readAllBytes).isInstanceOf(IOException.class)
                    .hasMessageContaining("invalid byte count");
            assertThat(aborts).hasValue(1);
        }
        assertThat(aborts).hasValue(1);
    }

    @Test
    void cleanupFailureDoesNotHideReadFailureOrRunTwice() throws IOException {
        var aborts = new AtomicInteger();
        var interrupted = new IOException("transport interrupted");
        var cleanup = new IllegalStateException("transport cleanup failed");
        try (var input = new ExactObjectReadStream(new InputStream() {
            @Override public int read() throws IOException { throw interrupted; }
        }, () -> {
            aborts.incrementAndGet();
            throw cleanup;
        }, 1)) {
            assertThatThrownBy(input::read).isSameAs(interrupted);
            assertThat(interrupted.getSuppressed()).containsExactly(cleanup);
        }
        assertThat(aborts).hasValue(1);
    }

    @Test
    void gracefulCloseFailureIsReportedWithoutRepeatingTerminalAction() throws IOException {
        var closes = new AtomicInteger();
        var aborts = new AtomicInteger();
        var input = new ExactObjectReadStream(new ByteArrayInputStream(new byte[]{1}) {
            @Override public void close() throws IOException {
                closes.incrementAndGet();
                throw new IOException("close failed");
            }
        }, aborts::incrementAndGet, 1);
        assertThat(input.read()).isEqualTo(1);
        assertThatThrownBy(input::close).isInstanceOf(IOException.class).hasMessage("close failed");
        input.close();
        assertThat(closes).hasValue(1);
        assertThat(aborts).hasValue(0);
    }

    @Test
    void concurrentCloseCancelsThePendingReaderAndOwnsTheOnlyTerminalAction() throws Exception {
        var entered = new CountDownLatch(1);
        var released = new CountDownLatch(1);
        var aborts = new AtomicInteger();
        var closes = new AtomicInteger();
        var body = new InputStream() {
            @Override
            public int read() throws IOException {
                entered.countDown();
                try {
                    if (!released.await(5, TimeUnit.SECONDS)) throw new IOException("reader did not exit");
                    return 1;
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IOException(interrupted);
                }
            }

            @Override public void close() { closes.incrementAndGet(); }
        };
        var input = new ExactObjectReadStream(body, () -> {
            aborts.incrementAndGet();
            released.countDown();
        }, 1);
        var worker = Executors.newFixedThreadPool(3);
        try {
            var reading = worker.submit(() -> {
                assertThatThrownBy(input::read).isInstanceOf(IOException.class).hasMessageContaining("closed");
            });
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            var firstClose = worker.submit(() -> {
                input.close();
                return null;
            });
            var secondClose = worker.submit(() -> {
                input.close();
                return null;
            });
            firstClose.get(5, TimeUnit.SECONDS);
            secondClose.get(5, TimeUnit.SECONDS);
            reading.get(5, TimeUnit.SECONDS);
            assertThat(aborts).hasValue(1);
            assertThat(closes).hasValue(0);
        } finally {
            released.countDown();
            worker.shutdownNow();
            input.close();
        }
    }

    private static final class ObservedBody extends ByteArrayInputStream {
        private final AtomicInteger reads = new AtomicInteger();
        private final AtomicInteger largestRequest = new AtomicInteger();
        private final AtomicInteger closes = new AtomicInteger();
        private final AtomicInteger aborts = new AtomicInteger();

        private ObservedBody(byte[] bytes) { super(bytes); }

        private ExactObjectReadStream open(long length) {
            return new ExactObjectReadStream(this, aborts::incrementAndGet, length);
        }

        @Override
        public synchronized int read() {
            reads.incrementAndGet();
            return super.read();
        }

        @Override
        public synchronized int read(byte[] bytes, int offset, int length) {
            reads.incrementAndGet();
            largestRequest.accumulateAndGet(length, Math::max);
            return super.read(bytes, offset, length);
        }

        @Override public void close() { closes.incrementAndGet(); }
    }
}
