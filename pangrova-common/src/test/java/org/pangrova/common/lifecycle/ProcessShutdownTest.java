package org.pangrova.common.lifecycle;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.common.concurrency.ManagedExecutorFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A process exit must join the actual startup owner before closing a running server. */
@Timeout(15)
final class ProcessShutdownTest {
    @Test
    void cancellationWaitsForRollbackAndClosesTheAlreadyRunningCoordinator() throws Exception {
        var starter = ManagedExecutorFactory.newSingleThreadExecutor("startup-cancel-test");
        var hook = new AtomicReference<ProcessShutdown>();
        var entering = new CountDownLatch(1);
        var closed = new ArrayList<String>();
        try {
            var result = starter.submit(() -> {
                var owner = new ProcessShutdown();
                hook.set(owner);
                entering.countDown();
                try {
                    new CountDownLatch(1).await();
                    throw new AssertionError("Startup must be cancelled");
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    owner.failed(failure, () -> closed.add("worker"), () -> {
                        assertThat(Thread.currentThread().isInterrupted()).isFalse();
                        closed.add("coordinator");
                    });
                    assertThat(failure.getSuppressed()).isEmpty();
                    return Thread.currentThread().isInterrupted();
                }
            });
            assertThat(entering.await(5, TimeUnit.SECONDS)).isTrue();
            hook.get().run();
            assertThat(closed).containsExactly("worker", "coordinator");
            assertThat(result.get(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            starter.shutdownNow();
            assertThat(starter.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void wrongOwnerAndRepeatedPublicationCannotReplaceTheOriginalCleanup() throws Exception {
        var startup = new ProcessShutdown();
        var calls = new AtomicInteger();
        var foreign = ManagedExecutorFactory.newSingleThreadExecutor("foreign-startup");
        try {
            foreign.submit(() -> assertThatThrownBy(() -> startup.started(calls::incrementAndGet))
                    .isInstanceOf(IllegalStateException.class)).get(5, TimeUnit.SECONDS);
            assertThatThrownBy(startup::run).isInstanceOf(IllegalStateException.class);
            startup.started(calls::incrementAndGet);
            assertThatThrownBy(() -> startup.started(() -> calls.addAndGet(2)))
                    .isInstanceOf(IllegalStateException.class);
            startup.run();
            startup.run();
            assertThat(calls.get()).isOne();
        } finally {
            foreign.shutdownNow();
            assertThat(foreign.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void shutdownAfterPublicationNeverInterruptsTheReusedStartupThread() throws Exception {
        var starter = ManagedExecutorFactory.newSingleThreadExecutor("startup-handoff");
        var reused = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var calls = new AtomicInteger();
        try {
            var hook = starter.submit(() -> {
                var process = new ProcessShutdown();
                process.started(calls::incrementAndGet);
                return process;
            }).get(5, TimeUnit.SECONDS);
            var next = starter.submit(() -> {
                reused.countDown();
                return release.await(5, TimeUnit.SECONDS) && !Thread.currentThread().isInterrupted();
            });
            assertThat(reused.await(5, TimeUnit.SECONDS)).isTrue();
            hook.run();
            release.countDown();
            assertThat(next.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(calls.get()).isOne();
        } finally {
            release.countDown();
            starter.shutdownNow();
            assertThat(starter.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void timeoutDuringStartupCannotAcknowledgeShutdownOrConsumeALateCleanup() throws Exception {
        var starter = ManagedExecutorFactory.newSingleThreadExecutor("late-startup");
        var installed = new CompletableFuture<ProcessShutdown>();
        var cancelled = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var closes = new AtomicInteger();
        try {
            var started = starter.submit(() -> {
                var hook = new ProcessShutdown(Duration.ofMillis(50));
                installed.complete(hook);
                try {
                    new CountDownLatch(1).await();
                    throw new AssertionError("Expected startup cancellation");
                } catch (InterruptedException expected) {
                    cancelled.countDown();
                }
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                hook.started(closes::incrementAndGet);
                return true;
            });
            var hook = installed.get(5, TimeUnit.SECONDS);
            assertThatThrownBy(hook::run).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Timed out joining process startup");
            assertThat(cancelled.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(hook::run).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Timed out joining process startup");
            assertThat(closes.get()).isZero();
            release.countDown();
            assertThat(started.get(5, TimeUnit.SECONDS)).isTrue();
            hook.run();
            hook.run();
            assertThat(closes.get()).isOne();
        } finally {
            release.countDown();
            starter.shutdownNow();
            assertThat(starter.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void waitingForAnActiveCleanupCanTimeOutWithoutElectingAnotherCloser() throws Exception {
        var closer = ManagedExecutorFactory.newSingleThreadExecutor("late-cleanup");
        var hook = new ProcessShutdown(Duration.ofMillis(50));
        var cleaning = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var closes = new AtomicInteger();
        try {
            hook.started(() -> {
                closes.incrementAndGet();
                cleaning.countDown();
                try {
                    assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            });
            var active = closer.submit(hook);
            assertThat(cleaning.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(hook::run).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Timed out joining process shutdown");
            assertThat(active.isDone()).isFalse();
            release.countDown();
            active.get(5, TimeUnit.SECONDS);
            hook.run();
            assertThat(closes.get()).isOne();
        } finally {
            release.countDown();
            closer.shutdownNow();
            assertThat(closer.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void rollbackCannotJoinItsOwnStartup() {
        var hook = new ProcessShutdown();
        var failure = new IllegalStateException("startup failed");
        hook.failed(failure, hook::run);
        hook.run();
        assertThat(failure.getSuppressed()).isEmpty();
    }

    @Test
    void reentrantShutdownDoesNotJoinItsOwnCleanup() {
        var hook = new ProcessShutdown();
        var closes = new AtomicInteger();
        hook.started(() -> {
            closes.incrementAndGet();
            hook.run();
        });
        hook.run();
        assertThat(closes.get()).isOne();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shutdownHookJoinsInterruptedMainUntilCleanupExits(boolean failClose) throws Exception {
        var threads = ManagedExecutorFactory.newFixedThreadPool("shutdown-race-test", 2);
        var hook = new AtomicReference<ProcessShutdown>();
        var closing = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var joining = new CountDownLatch(1);
        var closes = new AtomicInteger();
        var failure = new IllegalStateException("close failed");
        try {
            var main = threads.submit(() -> {
                var owner = new ProcessShutdown();
                hook.set(owner);
                owner.started(() -> {
                    closes.incrementAndGet();
                    assertThat(Thread.currentThread().isInterrupted()).isFalse();
                    closing.countDown();
                    try {
                        assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(interrupted);
                    }
                    if (failClose) throw failure;
                });
                Thread.currentThread().interrupt();
                if (failClose) {
                    assertThatThrownBy(owner::run).isSameAs(failure);
                } else {
                    owner.run();
                }
                return Thread.currentThread().isInterrupted();
            });
            assertThat(closing.await(5, TimeUnit.SECONDS)).isTrue();
            var exit = threads.submit(() -> {
                Thread.currentThread().interrupt();
                joining.countDown();
                hook.get().run();
                return Thread.currentThread().isInterrupted();
            });
            assertThat(joining.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> exit.get(200, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
            release.countDown();
            assertThat(exit.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(main.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(closes.get()).isOne();
        } finally {
            release.countDown();
            threads.shutdownNow();
            assertThat(threads.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void normalExitClosesBothServicesOnceEvenWhenWorkerCloseFails() {
        var hook = new ProcessShutdown();
        List<String> closed = new ArrayList<>();
        var failure = new IllegalStateException("worker close failed");
        hook.started(() -> ResourceCloser.closeAll(null, () -> {
            closed.add("worker");
            throw failure;
        }, () -> closed.add("coordinator")));
        assertThatThrownBy(hook::run).isSameAs(failure);
        hook.run();
        assertThat(closed).containsExactly("worker", "coordinator");
    }
}
