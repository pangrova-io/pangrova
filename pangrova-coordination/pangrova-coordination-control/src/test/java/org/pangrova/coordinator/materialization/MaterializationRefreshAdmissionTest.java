package org.pangrova.coordinator.materialization;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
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
        var admission = new MaterializationRefreshAdmission(executor, 2);
        var slow = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var calls = new AtomicInteger();
        Runnable refresh = () -> {
            if (calls.incrementAndGet() == 1) {
                entered.countDown();
                waitFor(slow);
            }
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
        var admission = new MaterializationRefreshAdmission(executor, 2);
        var hold = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var term = new AtomicLong(1);
        var calls = new AtomicInteger();
        try {
            executor.execute(() -> { entered.countDown(); waitFor(hold); });
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            admission.offer(() -> term.get() == 1, calls::incrementAndGet);
            assertThat(admission.inFlight()).isEqualTo(2);
            term.set(2);
            hold.countDown();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(admission.inFlight()).isZero());
            assertThat(calls.get()).isZero();
            admission.offer(() -> term.get() == 2, calls::incrementAndGet);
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
        var admission = new MaterializationRefreshAdmission(executor, 2);
        executor.shutdown();
        admission.offer(() -> true, () -> { throw new AssertionError("unexpected callback"); });
        assertThat(admission.inFlight()).isZero();
        admission.drain(5_000);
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
