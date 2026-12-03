package org.pangrova.testing.integration.e2e.fixture;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ForkJoinTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BlockingSqlClientsTest {

    @Test
    void concurrentBlockingCallersLeaveTheAsyncCompletionExecutorAvailable() throws Exception {
        int concurrency = 5;
        var entered = new CountDownLatch(concurrency);
        var release = new CountDownLatch(1);
        List<CompletableFuture<Thread>> calls;
        try (var clients = new BlockingSqlClients(concurrency)) {
            calls = IntStream.range(0, concurrency)
                    .mapToObj(i -> CompletableFuture.supplyAsync(() -> {
                        assertThat(ForkJoinTask.inForkJoinPool()).isFalse();
                        entered.countDown();
                        try {
                            if (!release.await(5, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("Client release was not published");
                            }
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException("Client wait interrupted", failure);
                        }
                        return Thread.currentThread();
                    }, clients))
                    .toList();
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                CompletableFuture.runAsync(release::countDown).get(5, TimeUnit.SECONDS);
                assertThat(calls.stream().map(CompletableFuture::join).distinct().count())
                        .isEqualTo(concurrency);
            } finally {
                release.countDown();
            }
        }
        assertThat(calls).allSatisfy(call -> assertThat(call).isCompleted());
    }

    @Test
    void closeWaitsForTheActualCallerToExit() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var callerExited = new AtomicBoolean();
        var clients = new BlockingSqlClients(1);
        try {
            var call = CompletableFuture.runAsync(() -> {
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Client release was not published");
                    }
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Client wait interrupted", failure);
                }
                callerExited.set(true);
            }, clients);
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            var closing = new CompletableFuture<Void>();
            Thread closer = new Thread(() -> {
                try {
                    clients.close();
                    if (!callerExited.get()) {
                        throw new IllegalStateException("Executor closed with live client");
                    }
                    closing.complete(null);
                } catch (RuntimeException failure) {
                    closing.completeExceptionally(failure);
                }
            }, "test-client-closer");
            closer.setDaemon(true);
            closer.start();
            try {
                org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(5))
                        .untilAsserted(() -> assertThatThrownBy(() -> clients.execute(() -> { }))
                                .isInstanceOf(RejectedExecutionException.class));
                assertThat(closing).isNotDone();
            } finally {
                release.countDown();
            }
            closing.get(5, TimeUnit.SECONDS);
            assertThat(call).isCompleted();
        } finally {
            release.countDown();
            clients.close();
        }
    }

    @Test
    void clientFailureSurfacesAndClosingStopsAdmission() {
        var clients = new BlockingSqlClients(1);
        var failure = new IllegalStateException("SQL failed");
        try (clients) {
            var call = CompletableFuture.runAsync(() -> { throw failure; }, clients);
            assertThatThrownBy(call::join).hasCause(failure);
        }
        assertThatThrownBy(() -> clients.execute(() -> { }))
                .isInstanceOf(RejectedExecutionException.class);
    }
}
