package org.pangrova.worker.dataset;

import org.junit.jupiter.api.Test;
import org.pangrova.worker.task.TaskManager;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeRealtimeMergeDeadlineTest {
    @Test
    void usesTheOwnedWorkerTimerAndCancelsTheOriginalExpiration() throws Exception {
        var executor = new ScheduledThreadPoolExecutor(1);
        executor.setRemoveOnCancelPolicy(true);
        try (var tasks = TaskManager.forHttpWiringOnly()) {
            var cleanup = new CountDownLatch(1);
            long deadline = System.currentTimeMillis();
            var expiry = new NativeRealtimeMergeControl.Deadline(new ReentrantLock(), deadline, cleanup::countDown);
            assertThatThrownBy(() -> tasks.scheduleControlCleanup(deadline, expiry))
                    .isInstanceOf(IllegalStateException.class);
            tasks.startPeriodicCleanup(executor, Duration.ofMinutes(2), Duration.ofMinutes(1));
            var cancel = tasks.scheduleControlCleanup(deadline, expiry);
            assertThat(cleanup.await(5, TimeUnit.SECONDS)).isTrue();
            executor.submit(cancel).get(5, TimeUnit.SECONDS);
            assertThat(executor.getQueue()).hasSize(1);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void neverReleasesAnUnexpiredOrExecutingOwner() throws Exception {
        var lock = new ReentrantLock();
        var drains = new AtomicInteger();
        new NativeRealtimeMergeControl.Deadline(lock, Long.MAX_VALUE, drains::incrementAndGet).run();
        assertThat(drains.get()).isZero();
        var expiry = new NativeRealtimeMergeControl.Deadline(lock, System.currentTimeMillis(), drains::incrementAndGet);
        lock.lock();
        try {
            var sweep = new Thread(expiry);
            sweep.start();
            sweep.join(5_000);
            assertThat(sweep.isAlive()).isFalse();
            assertThat(drains.get()).isZero();
        } finally {
            lock.unlock();
        }
        expiry.run();
        assertThat(drains.get()).isOne();
    }

    @Test
    void failedLocalDrainLeavesTheTimerAvailableForCleanup() {
        var drains = new AtomicInteger();
        var expiry = new NativeRealtimeMergeControl.Deadline(new ReentrantLock(), System.currentTimeMillis(), () -> {
            if (drains.incrementAndGet() == 1) throw new IllegalStateException("local drain not confirmed");
        });
        expiry.run();
        expiry.run();
        assertThat(drains.get()).isEqualTo(2);
    }
}
