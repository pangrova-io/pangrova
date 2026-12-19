package org.pangrova.shuffle.server;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class ShuffleMaintenanceDrainTest {
    @Test
    void retirementWaitsForTheEnteredSweepEvenWhenTheCloserWasInterrupted() throws Exception {
        var maintenance = Executors.newSingleThreadScheduledExecutor();
        var entered = new CountDownLatch(1);
        var allowExit = new CountDownLatch(1);
        var closing = Executors.newSingleThreadExecutor();
        try {
            var sweep = maintenance.submit(() -> {
                entered.countDown();
                return allowExit.await(5, TimeUnit.SECONDS);
            });
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            maintenance.shutdown();
            var checking = new CountDownLatch(1);
            var retirement = closing.submit(() -> {
                Thread.currentThread().interrupt();
                checking.countDown();
                ShuffleServerRuntime.awaitMaintenanceDrain(maintenance);
                return Thread.interrupted();
            });
            assertThat(checking.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(retirement.isDone()).isFalse();
            allowExit.countDown();
            assertThat(sweep.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(retirement.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(maintenance.isTerminated()).isTrue();
        } finally {
            allowExit.countDown();
            maintenance.shutdownNow();
            closing.shutdownNow();
        }
    }
}
