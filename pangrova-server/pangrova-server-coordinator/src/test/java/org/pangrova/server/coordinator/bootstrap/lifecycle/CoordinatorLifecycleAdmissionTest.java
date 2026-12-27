package org.pangrova.server.coordinator.bootstrap.lifecycle;

import java.nio.channels.Pipe;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Pure process-control failures; no task execution, ACK, or database durability is simulated. */
class CoordinatorLifecycleAdmissionTest {
    @Test
    void closeInterruptsOnlyTheEnrollmentWaitAndJoinsTheStartupOwner() throws Exception {
        var lifecycle = new CoordinatorLifecycleAdmission();
        var entered = new CountDownLatch(1);
        var signal = new CountDownLatch(1);
        var exits = new AtomicInteger();
        var pool = ManagedExecutorFactory.newFixedThreadPool("coordinator-enrollment-close", 2);
        try {
            var starter = pool.submit(() -> {
                lifecycle.beginStart();
                try {
                    assertThatThrownBy(() -> lifecycle.awaitEnrollment(() -> {
                        assertThat(Thread.holdsLock(lifecycle)).isFalse();
                        entered.countDown();
                        try {
                            signal.await(10, TimeUnit.MINUTES);
                        } catch (InterruptedException stopped) {
                            Thread.currentThread().interrupt();
                        }
                    })).isInstanceOf(IllegalStateException.class).hasMessageContaining("stopped during enrollment");
                    exits.incrementAndGet();
                    return Thread.currentThread().isInterrupted();
                } finally {
                    lifecycle.endStart(false);
                }
            });
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            var closed = pool.submit(() -> lifecycle.close(() -> assertThat(exits).hasValue(1)));
            closed.get(5, TimeUnit.SECONDS);
            assertThat(starter.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(lifecycle.isRunning()).isFalse();
        } finally {
            signal.countDown();
            ExecutorDrain.shutdownAndAwait(pool, 5000);
        }
    }

    @Test
    void closeAfterEnrollmentDoesNotInterruptLaterStartupWork() throws Exception {
        var lifecycle = new CoordinatorLifecycleAdmission();
        var entered = new CountDownLatch(1);
        var finish = new CountDownLatch(1);
        var closer = new AtomicReference<Thread>();
        var pool = ManagedExecutorFactory.newFixedThreadPool("coordinator-startup-close", 2);
        try {
            var starter = pool.submit(() -> {
                lifecycle.beginStart();
                try {
                    lifecycle.awaitEnrollment(() -> { });
                    entered.countDown();
                    return finish.await(10, TimeUnit.SECONDS) && !Thread.currentThread().isInterrupted();
                } finally {
                    lifecycle.endStart(true);
                }
            });
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            var closed = pool.submit(() -> {
                closer.set(Thread.currentThread());
                lifecycle.close(() -> { });
            });
            await().atMost(Duration.ofSeconds(5))
                    .until(() -> closer.get() != null && closer.get().getState() == Thread.State.WAITING);
            assertThat(closed.isDone()).isFalse();
            finish.countDown();
            assertThat(starter.get(5, TimeUnit.SECONDS)).isTrue();
            closed.get(5, TimeUnit.SECONDS);
            assertThat(lifecycle.isRunning()).isFalse();
        } finally {
            finish.countDown();
            ExecutorDrain.shutdownAndAwait(pool, 5000);
        }
    }

    @Test
    void processWaitRetainsOwnershipAcrossPreStartCloseAndFailedCleanup() throws Exception {
        var lifecycle = new CoordinatorLifecycleAdmission();
        var pipe = Pipe.open();
        var returned = new CountDownLatch(1);
        Thread waiter = new Thread(() -> {
            try {
                lifecycle.awaitShutdown();
                returned.countDown();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }, "coordinator-process-wait-test");
        waiter.start();
        try {
            await().atMost(Duration.ofSeconds(5))
                    .until(() -> waiter.getState() == Thread.State.WAITING);
            lifecycle.close(() -> { throw new AssertionError("Pre-start close must not claim cleanup"); });
            lifecycle.beginStart();
            lifecycle.endStart(true);
            var failure = new IllegalStateException("real owner still open");
            assertThatThrownBy(() -> lifecycle.close(() -> { throw failure; })).isSameAs(failure);
            assertThat(returned.getCount()).isEqualTo(1);
            assertThat(pipe.source().isOpen()).isTrue();
            lifecycle.close(() -> {
                try { pipe.source().close(); pipe.sink().close(); }
                catch (java.io.IOException cleanup) { throw new IllegalStateException(cleanup); }
            });
            assertThat(returned.await(5, TimeUnit.SECONDS)).isTrue();
            waiter.join(5000);
            assertThat(waiter.isAlive()).isFalse();
            assertThat(pipe.source().isOpen()).isFalse();
            assertThat(pipe.sink().isOpen()).isFalse();
            lifecycle.awaitShutdown();
        } finally {
            waiter.interrupt();
            waiter.join(5000);
            pipe.source().close();
            pipe.sink().close();
        }
    }

    @Test
    void processWaitIsInterruptibleWithoutClaimingShutdown() throws Exception {
        var lifecycle = new CoordinatorLifecycleAdmission();
        lifecycle.beginStart();
        lifecycle.endStart(true);
        var interrupted = new CountDownLatch(1);
        Thread waiter = new Thread(() -> {
            try { lifecycle.awaitShutdown(); }
            catch (InterruptedException expected) { interrupted.countDown(); }
        }, "coordinator-process-interrupt-test");
        waiter.start();
        try {
            await().atMost(Duration.ofSeconds(5))
                    .until(() -> waiter.getState() == Thread.State.WAITING);
            waiter.interrupt();
            assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
            waiter.join(5000);
            assertThat(waiter.isAlive()).isFalse();
            assertThat(lifecycle.isRunning()).isTrue();
            lifecycle.close(() -> { });
            lifecycle.awaitShutdown();
        } finally {
            waiter.interrupt();
            waiter.join(5000);
            lifecycle.close(() -> { });
        }
    }

    @Test
    void failedDependencyRetainsCloseObligationAndSuccessfulExitIsNotRepeated() throws Exception {
        var lifecycle = new CoordinatorLifecycleAdmission();
        var pipe = Pipe.open();
        var attempts = new AtomicInteger();
        var exits = new AtomicInteger();
        lifecycle.beginStart();
        lifecycle.endStart(true);
        Runnable cleanup = () -> {
            lifecycle.step("sink", () -> {
                try { pipe.sink().close(); }
                catch (java.io.IOException failure) { throw new IllegalStateException(failure); }
                exits.incrementAndGet();
            });
            lifecycle.step("source", () -> {
                if (attempts.incrementAndGet() == 1) throw new IllegalStateException("control close boundary failure");
                try { pipe.source().close(); }
                catch (java.io.IOException failure) { throw new IllegalStateException(failure); }
            });
        };
        try {
            assertThatThrownBy(() -> lifecycle.close(cleanup)).isInstanceOf(IllegalStateException.class);
            assertThat(lifecycle.isRunning()).isFalse();
            assertThat(pipe.source().isOpen()).isTrue();
            assertThat(pipe.sink().isOpen()).isFalse();
            lifecycle.close(cleanup);
            lifecycle.close(cleanup);
            assertThat(pipe.source().isOpen()).isFalse();
            assertThat(exits).hasValue(1);
            assertThat(attempts).hasValue(2);
            assertThatThrownBy(lifecycle::beginStart).isInstanceOf(IllegalStateException.class);
        } finally { pipe.sink().close(); pipe.source().close(); }
    }

    @Test
    void dependencyCannotJoinItsOwnUnfinishedStep() {
        var lifecycle = new CoordinatorLifecycleAdmission();
        assertThatThrownBy(() -> lifecycle.step("owner", () -> lifecycle.step("owner", () -> { })))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("join itself");
        lifecycle.step("owner", () -> { });
    }

    @Test
    void configurationClosesWhenStartupIsClaimedEvenIfStartupFails() {
        var lifecycle = new CoordinatorLifecycleAdmission();
        assertThat(lifecycle.canConfigureStartup()).isTrue();
        lifecycle.beginStart();
        assertThat(lifecycle.isRunning()).isFalse();
        assertThat(lifecycle.canConfigureStartup()).isFalse();
        lifecycle.endStart(false);
        assertThat(lifecycle.canConfigureStartup()).isFalse();
        lifecycle.close(() -> { });
    }

    @Test
    void invalidCallbacksAreRejectedWithoutChangingAdmission() {
        var lifecycle = new CoordinatorLifecycleAdmission();
        assertThatThrownBy(() -> lifecycle.close(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> lifecycle.step("owner", null)).isInstanceOf(NullPointerException.class);
        lifecycle.beginStart();
        lifecycle.endStart(true);
        assertThat(lifecycle.isRunning()).isTrue();
        lifecycle.close(() -> { });
    }
}
