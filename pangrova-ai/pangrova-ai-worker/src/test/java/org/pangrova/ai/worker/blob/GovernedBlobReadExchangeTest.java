package org.pangrova.ai.worker.blob;

import org.junit.jupiter.api.Test;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GovernedBlobReadExchangeTest {
    @Test
    void cancellationAbortsPublishedBodyAndJoinsItsActualReader() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var owner = new AtomicReference<GovernedBlobReadExchange>();
        var aborts = new AtomicInteger();
        var executor = Executors.newSingleThreadExecutor();
        try {
            var work = executor.submit(() -> {
                var exchange = new GovernedBlobReadExchange();
                owner.set(exchange);
                InputStream backend = new InputStream() {
                    @Override
                    public int read() throws IOException {
                        entered.countDown();
                        try {
                            if (!release.await(5, TimeUnit.SECONDS)) {
                                throw new IOException("Unterminated provider read");
                            }
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new IOException(failure);
                        }
                        return -1;
                    }
                };
                try (var body = new ExactObjectReadStream(backend, () -> {
                    aborts.incrementAndGet();
                    release.countDown();
                }, 1)) {
                    exchange.attach(body);
                    return body.read();
                } finally {
                    exchange.finish();
                }
            });
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            var exchange = owner.get();
            exchange.cancel();
            exchange.cancel();
            exchange.awaitTermination();
            assertThatThrownBy(() -> work.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(IOException.class);
            assertThat(aborts).hasValue(1);
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void preOpenCancellationAbortsLateResponseWithoutReadingIt() {
        var exchange = new GovernedBlobReadExchange();
        exchange.cancel();
        var aborts = new AtomicInteger();
        var response = new ExactObjectReadStream(new ByteArrayInputStream(new byte[] {17}),
                aborts::incrementAndGet, 1);
        assertThatThrownBy(() -> exchange.attach(response)).isInstanceOf(IOException.class);
        assertThat(aborts).hasValue(1);
        exchange.finish();
        exchange.awaitTermination();
    }

    @Test
    void absoluteExpirySignalsOriginalRequestAndRejectsLateBytes() throws Exception {
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var exchange = new GovernedBlobReadExchange();
        var signalled = new CountDownLatch(1);
        var instant = Instant.parse("2030-01-02T03:04:05Z");
        try {
            exchange.bindOpeningAbort(signalled::countDown);
            var response = new ExactObjectReadStream(new ByteArrayInputStream(new byte[] {17}), () -> {}, 1);
            exchange.attach(response);
            exchange.arm(scheduler, Clock.fixed(instant, ZoneOffset.UTC), instant.plusMillis(20));
            assertThat(signalled.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(exchange.expired()).isTrue();
            assertThatThrownBy(exchange::requireActive).isInstanceOf(IOException.class)
                    .hasMessageContaining("deadline expired");
            response.close();
        } finally {
            exchange.finish();
            scheduler.shutdownNow();
            assertThat(scheduler.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void healthyCompletionDisarmsTimerBeforeItCanAffectAReusedConnection() throws Exception {
        var scheduler = new ScheduledThreadPoolExecutor(1);
        scheduler.setRemoveOnCancelPolicy(true);
        var exchange = new GovernedBlobReadExchange();
        var signals = new AtomicInteger();
        var instant = Instant.parse("2030-01-02T03:04:05Z");
        try {
            exchange.bindOpeningAbort(signals::incrementAndGet);
            exchange.arm(scheduler, Clock.fixed(instant, ZoneOffset.UTC), instant.plusSeconds(30));
            var enqueued = scheduler.getQueue().peek();
            assertThat(enqueued).isNotNull();
            exchange.finish();
            assertThat(scheduler.getQueue()).isEmpty();
            // Even if the executor retained an old task reference, it cannot touch the old request.
            enqueued.run();
            assertThat(signals).hasValue(0);
            assertThat(exchange.expired()).isFalse();
        } finally {
            exchange.finish();
            scheduler.shutdownNow();
            assertThat(scheduler.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void taskRegistrationOutlivesReaderUntilDeadlineAbortHasActuallyExited() throws Exception {
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var finisher = Executors.newSingleThreadExecutor();
        var signalStarted = new CountDownLatch(1);
        var allowSignalToFinish = new CountDownLatch(1);
        var unregistered = new AtomicBoolean();
        var instant = Instant.parse("2030-01-02T03:04:05Z");
        var exchange = new GovernedBlobReadExchange();
        try {
            var owner = exchange.ownRegistration(() -> () -> unregistered.set(true));
            exchange.bindOpeningAbort(() -> {
                signalStarted.countDown();
                try {
                    if (!allowSignalToFinish.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("test signal stalled");
                    }
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(failure);
                }
            });
            exchange.arm(scheduler, Clock.fixed(instant, ZoneOffset.UTC), instant.plusMillis(10));
            assertThat(signalStarted.await(2, TimeUnit.SECONDS)).isTrue();
            var enteredClose = new CountDownLatch(1);
            var closer = new AtomicReference<Thread>();
            var closing = finisher.submit(() -> {
                closer.set(Thread.currentThread());
                enteredClose.countDown();
                owner.close();
            });
            assertThat(enteredClose.await(2, TimeUnit.SECONDS)).isTrue();
            org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(2))
                    .until(() -> closing.isDone() || closer.get().getState() == Thread.State.WAITING);
            assertThat(closing).isNotDone();
            assertThat(unregistered).isFalse();
            allowSignalToFinish.countDown();
            closing.get(2, TimeUnit.SECONDS);
            assertThat(unregistered).isTrue();
        } finally {
            allowSignalToFinish.countDown();
            scheduler.shutdownNow();
            finisher.shutdownNow();
            assertThat(scheduler.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            assertThat(finisher.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void failedProviderAbortIsNotUnregisteredOrReportedAsClean() {
        var exchange = new GovernedBlobReadExchange();
        var unregistered = new AtomicBoolean();
        var registered = exchange.ownRegistration(() -> () -> unregistered.set(true));
        exchange.bindOpeningAbort(() -> { throw new IllegalStateException("provider abort failed"); });
        exchange.cancel();
        assertThatThrownBy(registered::close).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("did not verify provider cleanup");
        assertThat(unregistered).isFalse();
        assertThatThrownBy(exchange::awaitTermination).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("did not verify provider cleanup");
    }

    @Test
    void activeReaderCannotJoinItsOwnTransport() {
        var exchange = new GovernedBlobReadExchange();
        assertThatThrownBy(exchange::awaitTermination).isInstanceOf(IllegalStateException.class);
        exchange.finish();
        exchange.awaitTermination();
    }
}
