package org.pangrova.coordinator.query.statement;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class CompactionRunWakeupTest {
    @Test
    void reportsBeforeOrDuringWaitAreCoalescedAndScopedToOneRun() throws Exception {
        var first = new CompactionRunWakeup();
        var second = new CompactionRunWakeup();
        for (int i = 0; i < 1000; i++) first.signal();
        assertThat(first.await(0)).isEqualTo(CompactionRunWakeup.Result.SIGNALLED);
        assertThat(first.await(0)).isEqualTo(CompactionRunWakeup.Result.TIMED_OUT);
        assertThat(second.await(0)).isEqualTo(CompactionRunWakeup.Result.TIMED_OUT);
        var executor = Executors.newSingleThreadExecutor();
        try {
            var entered = new CountDownLatch(1);
            var wait = executor.submit(() -> {
                entered.countDown();
                return first.await(30_000);
            });
            assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
            first.signal();
            assertThat(wait.get(2, TimeUnit.SECONDS)).isEqualTo(CompactionRunWakeup.Result.SIGNALLED);
            // A report-free bounded visit still polls its original durable state.
            assertThat(first.await(1)).isEqualTo(CompactionRunWakeup.Result.TIMED_OUT);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void closeWakesActualPendingVisitorAndLaterReportsDoNotRetainSignals() throws Exception {
        var progress = new CompactionRunWakeup();
        var executor = Executors.newSingleThreadExecutor();
        try {
            var entered = new CountDownLatch(1);
            var wait = executor.submit(() -> {
                entered.countDown();
                return progress.await(30_000);
            });
            assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
            progress.close();
            assertThat(wait.get(2, TimeUnit.SECONDS)).isEqualTo(CompactionRunWakeup.Result.CLOSED);
            progress.signal();
            assertThat(progress.await(0)).isEqualTo(CompactionRunWakeup.Result.CLOSED);
        } finally {
            executor.shutdownNow();
        }
    }
}
