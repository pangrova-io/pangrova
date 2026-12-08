package org.pangrova.filesystem.api.object;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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
    void localChannelCloseFailureRemainsObservableThroughRepeatedClose() throws IOException {
        var attempts = new AtomicInteger();
        IOException releaseFailure = new IOException("local channel close failed");
        var body = new ByteArrayInputStream(new byte[]{1, 2, 3}) {
            @Override public void close() throws IOException {
                attempts.incrementAndGet();
                throw releaseFailure;
            }
        };
        var input = new ExactObjectReadStream(body, body::close, 3);
        assertThat(input.read()).isEqualTo(1);
        assertThatThrownBy(input::close).isSameAs(releaseFailure);
        assertThatThrownBy(input::close).isInstanceOf(IOException.class)
                .hasCause(releaseFailure);
        assertThat(attempts).hasValue(1);
    }

    @Test
    void largeCallerBuffersDoNotEnlargeTheProviderReadWindow() throws IOException {
        byte[] content = new byte[256 * 1024 + 7];
        java.util.Arrays.fill(content, (byte) 42);
        var body = new ObservedBody(content);
        try (var input = body.open(content.length)) {
            byte[] buffer = new byte[content.length + 3];
            int total = 0;
            while (total < content.length) {
                int count = input.read(buffer, total + 1, buffer.length - total - 1);
                assertThat(count).isPositive().isLessThanOrEqualTo(64 * 1024);
                total += count;
            }
            assertThat(java.util.Arrays.copyOfRange(buffer, 1, total + 1)).containsExactly(content);
            assertThat(input.read()).isEqualTo(-1);
        }
        assertThat(body.largestRequest).hasValue(64 * 1024);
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
        var input = new ExactObjectReadStream(new InputStream() {
            @Override public int read() throws IOException { throw interrupted; }
        }, () -> {
            aborts.incrementAndGet();
            throw cleanup;
        }, 1);
        assertThatThrownBy(input::read).isSameAs(interrupted);
        assertThat(interrupted.getSuppressed()).containsExactly(cleanup);
        assertThatThrownBy(input::close).isInstanceOf(IOException.class).hasCauseReference(cleanup);
        assertThatThrownBy(input::close).isInstanceOf(IOException.class).hasCauseReference(cleanup);
        assertThat(aborts).hasValue(1);
    }

    @Test
    void gracefulCloseFailureIsReportedWithoutRepeatingTerminalAction() throws IOException {
        var closes = new AtomicInteger();
        var aborts = new AtomicInteger();
        var closeFailure = new IOException("close failed");
        var input = new ExactObjectReadStream(new ByteArrayInputStream(new byte[]{1}) {
            @Override public void close() throws IOException {
                closes.incrementAndGet();
                throw closeFailure;
            }
        }, aborts::incrementAndGet, 1);
        assertThat(input.read()).isEqualTo(1);
        assertThatThrownBy(input::close).isSameAs(closeFailure);
        assertThatThrownBy(input::close).isInstanceOf(IOException.class).hasCauseReference(closeFailure);
        assertThat(closes).hasValue(1);
        assertThat(aborts).hasValue(0);
    }

    @Test
    void partialAbortFailureRetainsTheUnprovenReleaseResult() throws IOException {
        var aborts = new AtomicInteger();
        var abortFailure = new IllegalStateException("abort failed");
        var input = new ExactObjectReadStream(new ByteArrayInputStream(new byte[]{1, 2}), () -> {
            aborts.incrementAndGet();
            throw abortFailure;
        }, 2);
        assertThat(input.read()).isEqualTo(1);
        assertThatThrownBy(input::close).isSameAs(abortFailure);
        assertThatThrownBy(input::close).isInstanceOf(IOException.class).hasCauseReference(abortFailure);
        assertThat(aborts).hasValue(1);
    }

    @Test
    void cancellationExceptionFromTheTerminalActionIsNotReleaseProof() {
        var cancelled = new CancellationException("transport cancellation did not complete");
        var input = new ExactObjectReadStream(new ByteArrayInputStream(new byte[]{1}), () -> {
            throw cancelled;
        }, 1);
        assertThatThrownBy(input::close).isSameAs(cancelled);
        assertThatThrownBy(input::close).isInstanceOf(IOException.class).hasCauseReference(cancelled);
    }

    @Test
    void tryWithResourcesKeepsTheReadFailurePrimaryWhenTerminationFails() {
        var interrupted = new IOException("transport interrupted");
        var cleanup = new IllegalStateException("abort failed");
        assertThatThrownBy(() -> {
            try (var input = new ExactObjectReadStream(new InputStream() {
                @Override public int read() throws IOException { throw interrupted; }
            }, () -> { throw cleanup; }, 1)) {
                input.read();
            }
        }).isSameAs(interrupted);
        assertThat(interrupted.getSuppressed()).hasSize(2);
        assertThat(interrupted.getSuppressed()[0]).isSameAs(cleanup);
        assertThat(interrupted.getSuppressed()[1]).isInstanceOf(IOException.class).hasCauseReference(cleanup);
    }

    @Test
    void concurrentCloseCannotReportReleaseWhileTheTerminalActionIsStillRunning() throws Exception {
        var abortStarted = new CountDownLatch(1);
        var finishAbort = new CountDownLatch(1);
        var repeatedCloseStarted = new CountDownLatch(1);
        var aborts = new AtomicInteger();
        var cleanup = new IllegalStateException("abort failed");
        var input = new ExactObjectReadStream(new ByteArrayInputStream(new byte[]{1}), () -> {
            aborts.incrementAndGet();
            abortStarted.countDown();
            try {
                if (!finishAbort.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("abort did not finish");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(interrupted);
            }
            throw cleanup;
        }, 1);
        var worker = Executors.newFixedThreadPool(2);
        try {
            var closing = worker.submit(() -> assertThatThrownBy(input::close).isSameAs(cleanup));
            assertThat(abortStarted.await(5, TimeUnit.SECONDS)).isTrue();
            var repeatedClose = worker.submit(() -> {
                repeatedCloseStarted.countDown();
                assertThatThrownBy(input::close).isInstanceOf(IOException.class).hasCauseReference(cleanup);
            });
            assertThat(repeatedCloseStarted.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> repeatedClose.get(100, TimeUnit.MILLISECONDS))
                    .isInstanceOf(TimeoutException.class);
            finishAbort.countDown();
            closing.get(5, TimeUnit.SECONDS);
            repeatedClose.get(5, TimeUnit.SECONDS);
            assertThat(aborts).hasValue(1);
        } finally {
            finishAbort.countDown();
            worker.shutdownNow();
        }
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
