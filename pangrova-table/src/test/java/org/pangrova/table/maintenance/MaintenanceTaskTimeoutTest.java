package org.pangrova.table.maintenance;

import org.pangrova.table.maintenance.enums.TriggerPriority;
import org.pangrova.table.api.maintenance.CompactionResult;
import org.pangrova.table.api.maintenance.MaintenanceStatus;
import org.pangrova.table.api.maintenance.OrphanCleanupResult;
import org.pangrova.table.api.maintenance.SnapshotExpirationResult;
import org.pangrova.table.api.maintenance.TableMaintenance;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Timeout and shutdown are stop requests, not actual connector/Worker retirement. */
class MaintenanceTaskTimeoutTest {
    private TimeoutTrackingSpi spi;
    private MaintenanceScheduler scheduler;

    @BeforeEach
    void setUp() {
        spi = new TimeoutTrackingSpi();
        var config = new MaintenanceConfig(
                Duration.ofMillis(1), Duration.ofHours(6), Duration.ofHours(12),
                Duration.ofMillis(1), Duration.ofHours(24), 5, 10, Duration.ofDays(3),
                Duration.ofDays(7), 100, 2, 1, 4, Duration.ofMillis(100));
        scheduler = new MaintenanceScheduler(spi, config);
    }

    @AfterEach
    void tearDown() {
        spi.allowExit();
        scheduler.close();
    }

    @Test
    void originalSlotRemainsOccupiedUntilActualStoppedOperationExits() throws Exception {
        scheduler.enqueueWithBackpressure(new MaintenanceTask("original", TriggerPriority.THRESHOLD, Instant.now()));
        scheduler.enqueueWithBackpressure(new MaintenanceTask("other", TriggerPriority.INTERVAL, Instant.now()));
        scheduler.processTaskQueue();

        assertThat(spi.entered.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(spi.stopping.await(3, TimeUnit.SECONDS)).isTrue();
        // Connector cleanup has genuinely entered but not yet returned.
        assertThat(scheduler.isInFlight("original")).isTrue();
        assertThat(scheduler.queueSize()).isOne();
        assertThat(spi.calls.get()).isOne();
        spi.allowExit();
        await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
            assertThat(scheduler.isInFlight("original")).isFalse();
            assertThat(scheduler.queueSize()).isZero();
            assertThat(spi.calls.get()).isEqualTo(2);
        });
        // The previous deadline must not interrupt the next owners on a reused executor thread.
        scheduler.enqueueWithBackpressure(new MaintenanceTask("original", TriggerPriority.INTERVAL, Instant.now()));
        scheduler.processTaskQueue();
        await().atMost(Duration.ofSeconds(3)).until(() -> spi.calls.get() == 3);
    }

    @Test
    void closeRefusesToClaimDrainBeforeActualOperationExitAndCanBeRetried() throws Exception {
        scheduler.enqueueWithBackpressure(new MaintenanceTask("original", TriggerPriority.THRESHOLD, Instant.now()));
        scheduler.processTaskQueue();
        assertThat(spi.entered.await(2, TimeUnit.SECONDS)).isTrue();
        assertThatThrownBy(() -> scheduler.closeAndDrain(50))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("not actually terminated");
        assertThat(spi.stopping.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(scheduler.isInFlight("original")).isTrue();
        spi.allowExit();
        scheduler.closeAndDrain(3_000);
        assertThat(scheduler.isInFlight("original")).isFalse();
    }

    @Test
    void formerLeaderStopsItsPolicyCycleButRetainsTheActualOwnerUntilItReturns() throws Exception {
        var longDeadline = new MaintenanceConfig(
                Duration.ofMillis(1), Duration.ofHours(6), Duration.ofHours(12), Duration.ofHours(1),
                Duration.ofHours(24), 5, 10, Duration.ofDays(3), Duration.ofDays(7), 100,
                2, 1, 4, Duration.ofMinutes(1));
        try (var leader = new MaintenanceScheduler(spi, longDeadline)) {
            leader.startPeriodicScan((after, limit) ->
                    new org.pangrova.table.api.maintenance.MaintenanceTableSource.Page(
                            java.util.List.of(), java.util.Optional.empty()));
            try {
                leader.enqueueWithBackpressure(new MaintenanceTask("old-policy", TriggerPriority.SCHEDULED_SCAN,
                        Instant.now()));
                leader.processTaskQueue();
                assertThat(spi.entered.await(2, TimeUnit.SECONDS)).isTrue();
                leader.stopPeriodicScan();
                assertThat(spi.stopping.await(2, TimeUnit.SECONDS)).isTrue();
                assertThat(leader.isInFlight("old-policy")).isTrue();
            } finally {
                spi.allowExit();
            }
            await().atMost(Duration.ofSeconds(3)).until(() -> !leader.isInFlight("old-policy"));
        }
    }

    private static final class TimeoutTrackingSpi implements TableMaintenance {
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch stopping = new CountDownLatch(1);
        private final CountDownLatch cleanup = new CountDownLatch(1);
        private final AtomicInteger calls = new AtomicInteger();

        void allowExit() { cleanup.countDown(); }

        @Override
        public CompactionResult compact(String tableName, Runnable requireActive) {
            requireActive.run();
            if (calls.incrementAndGet() != 1) return CompactionResult.completed(tableName, 5, 1, 1000L);
            entered.countDown();
            try {
                // Wait for the real scheduler stop request.
                new CountDownLatch(1).await();
            } catch (InterruptedException requested) {
                stopping.countDown();
                // A connector may need a separate bounded close/physical handoff.
                // Hold the actual owner until that cleanup exits, even after interruption.
                boolean joined = false;
                while (!joined) {
                    try {
                        cleanup.await();
                        joined = true;
                    } catch (InterruptedException stillStopping) {
                        // A concurrent close does not remove the owner's actual cleanup obligation.
                    }
                }
                Thread.currentThread().interrupt();
            }
            requireActive.run();
            throw new AssertionError("Stopped operation must not publish another result");
        }

        @Override
        public OrphanCleanupResult cleanOrphans(String tableName, Duration olderThan, Runnable requireActive) {
            return OrphanCleanupResult.completed(tableName, 0, 0L);
        }

        @Override
        public SnapshotExpirationResult expireSnapshots(String tableName, Duration olderThan, Runnable requireActive) {
            return SnapshotExpirationResult.completed(tableName, 0);
        }

        @Override
        public MaintenanceStatus getMaintenanceStatus(String tableName) {
            return MaintenanceStatus.reported(tableName, 0, 10, 500L, 3, 0, 0L, 0);
        }
    }
}
