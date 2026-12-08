package org.pangrova.coordinator.materialization;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.BooleanSupplier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.pangrova.common.concurrency.ManagedExecutorFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class MaterializationRefreshAdmissionTest {
    @Test
    void aLongRefreshDoesNotPreventLaterTicksAndCloseJoinsActualEnteredWork() throws Exception {
        var executor = ManagedExecutorFactory.newBoundedThreadPool("test-refresh", 2, 2);
        var admission = new MaterializationRefreshAdmission(executor, Runnable::run, 2);
        var slow = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var calls = new AtomicInteger();
        BooleanSupplier refresh = () -> {
            if (calls.incrementAndGet() == 1) {
                entered.countDown();
                waitFor(slow);
            }
            return false;
        };
        try {
            admission.offer(() -> true, refresh);
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(calls.get()).isEqualTo(2);
                assertThat(admission.inFlight()).isOne();
            });
            admission.offer(() -> true, refresh);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(calls.get()).isEqualTo(3);
                assertThat(admission.inFlight()).isOne();
            });
            admission.seal();
            admission.offer(() -> true, refresh);
            var draining = CompletableFuture.runAsync(() -> admission.drain(5_000));
            assertThat(draining).isNotDone();
            slow.countDown();
            draining.get(5, TimeUnit.SECONDS);
            assertThat(executor.isTerminated()).isTrue();
            assertThat(admission.inFlight()).isZero();
            assertThat(calls.get()).isEqualTo(3);
        } finally {
            slow.countDown();
            admission.drain(5_000);
        }
    }

    @Test
    void queuedCallbacksForAnEarlierLeadershipTermNeverStartAfterItEnds() throws Exception {
        var executor = ManagedExecutorFactory.newBoundedThreadPool("test-term", 1, 2);
        var admission = new MaterializationRefreshAdmission(executor, Runnable::run, 2);
        var hold = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var term = new AtomicLong(1);
        var calls = new AtomicInteger();
        try {
            executor.execute(() -> {
                entered.countDown();
                waitFor(hold);
            });
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            admission.offer(() -> term.get() == 1, () -> {
                calls.incrementAndGet();
                return false;
            });
            assertThat(admission.inFlight()).isEqualTo(2);
            term.set(2);
            hold.countDown();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(admission.inFlight()).isZero());
            assertThat(calls.get()).isZero();
            admission.offer(() -> term.get() == 2, () -> {
                calls.incrementAndGet();
                return false;
            });
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(calls.get()).isEqualTo(2);
                assertThat(admission.inFlight()).isZero();
            });
        } finally {
            hold.countDown();
            admission.drain(5_000);
        }
    }

    @Test
    void rejectedSubmissionDoesNotLeakSlots() {
        var executor = ManagedExecutorFactory.newBoundedThreadPool("test-rejected", 1, 1);
        var admission = new MaterializationRefreshAdmission(executor, Runnable::run, 2);
        executor.shutdown();
        admission.offer(() -> true, () -> { throw new AssertionError("unexpected callback"); });
        assertThat(admission.inFlight()).isZero();
        admission.drain(5_000);
    }

    @Test
    void settledBacklogContinuesWithoutAnotherTickAndIdleStopsTheChain() {
        var executor = (java.util.concurrent.ThreadPoolExecutor)
                ManagedExecutorFactory.newBoundedThreadPool("test-chain", 2, 2);
        var wakeups = new LinkedBlockingQueue<Runnable>();
        var admission = new MaterializationRefreshAdmission(executor, wakeups::add, 2);
        var due = new AtomicInteger(5);
        var settled = new AtomicInteger();
        var probes = new AtomicInteger();
        BooleanSupplier refresh = () -> {
            probes.incrementAndGet();
            boolean progressed = due.getAndUpdate(value -> Math.max(value - 1, 0)) > 0;
            if (progressed) settled.incrementAndGet();
            return progressed;
        };
        try {
            admission.offer(() -> true, refresh);
            for (int wave = 1; wave <= 3; wave++) {
                int expected = Math.min(5, wave * 2);
                await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                    assertThat(settled.get()).isEqualTo(expected);
                    assertThat(admission.inFlight()).isZero();
                    assertThat(executor.getActiveCount()).isZero();
                    assertThat(wakeups).hasSize(1);
                });
                wakeups.remove().run();
            }
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(probes.get()).isEqualTo(8);
                assertThat(admission.inFlight()).isZero();
                assertThat(executor.getActiveCount()).isZero();
                assertThat(wakeups).isEmpty();
            });
        } finally {
            admission.drain(5_000);
        }
    }

    @Test
    void settledContinuationRechecksTermBeforeSubmittingAnyAdditionalRefresh() {
        var executor = ManagedExecutorFactory.newBoundedThreadPool("test-chain-term", 1, 1);
        var wakeups = new LinkedBlockingQueue<Runnable>();
        var admission = new MaterializationRefreshAdmission(executor, wakeups::add, 1);
        var term = new AtomicLong(1);
        var calls = new AtomicInteger();
        try {
            admission.offer(() -> term.get() == 1, () -> {
                calls.incrementAndGet();
                return true;
            });
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(wakeups).hasSize(1));
            term.set(2);
            wakeups.remove().run();
            assertThat(calls.get()).isOne();
            assertThat(admission.inFlight()).isZero();
            assertThat(wakeups).isEmpty();
        } finally {
            admission.drain(5_000);
        }
    }

    private static void waitFor(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("test latch timeout");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("test interrupted", interrupted);
        }
    }
}
