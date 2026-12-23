package org.pangrova.ai.worker.blob;

import org.junit.jupiter.api.Test;
import org.pangrova.filesystem.api.object.ExactObjectReadStream;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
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
    void activeReaderCannotJoinItsOwnTransport() {
        var exchange = new GovernedBlobReadExchange();
        assertThatThrownBy(exchange::awaitTermination).isInstanceOf(IllegalStateException.class);
        exchange.finish();
        exchange.awaitTermination();
    }
}
