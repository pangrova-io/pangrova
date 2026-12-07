package org.pangrova.table.maintenance;

import org.pangrova.table.maintenance.enums.TriggerPriority;

import org.pangrova.table.api.maintenance.CompactionResult;
import org.pangrova.table.api.maintenance.MaintenanceStatus;
import org.pangrova.table.api.maintenance.MaintenanceTableSource;
import org.pangrova.table.api.maintenance.OrphanCleanupResult;
import org.pangrova.table.api.enums.ScheduledMaintenanceOutcome;
import org.pangrova.table.api.maintenance.SnapshotExpirationResult;
import org.pangrova.table.api.maintenance.TableMaintenance;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.connector.api.write.WriteResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link MaintenanceScheduler} concurrency safety and core logic.
 */
class MaintenanceSchedulerTest {

    private StubTableMaintenance spi;
    private MaintenanceConfig config;
    private MaintenanceScheduler scheduler;

    @BeforeEach
    void setUp() {
        spi = new StubTableMaintenance();
        config = new MaintenanceConfig(
            Duration.ofMillis(1),   // compactionInterval (very short for tests)
            Duration.ofHours(6),
            Duration.ofHours(12),
            Duration.ofMillis(1),   // compactionScanInterval
            Duration.ofHours(24),
            5,                      // minFilesToCompact
            10,                     // maxEqualityDeleteFiles
            Duration.ofDays(3),
            Duration.ofDays(7),
            100,
            2,                      // threads
            2,                      // maxConcurrentTasks
            4,                      // taskQueueCapacity
            Duration.ofSeconds(5)   // taskTimeout
        );
        scheduler = new MaintenanceScheduler(spi, config);
    }

    @AfterEach
    void tearDown() {
        scheduler.close();
    }

    @Test
    void classIsAnnotatedThreadSafe() {
        assertThat(MaintenanceScheduler.class.isAnnotationPresent(ThreadSafe.class))
            .as("MaintenanceScheduler must be annotated @ThreadSafe")
            .isTrue();
    }

    @Test
    void onWriteCompleteEnqueuesTaskWhenIntervalElapsed() {
        // Block SPI so the dispatched task stays in-flight and is observable
        spi.blockCompaction();
        WriteResult result = stubWriteResult();
        scheduler.onWriteComplete("table_a", result);
        // onWriteComplete enqueues AND immediately processes the queue,
        // so the task should now be in-flight (not sitting in the queue).
        assertThat(scheduler.isInFlight("table_a")).isTrue();
        assertThat(scheduler.queueSize()).isEqualTo(0);
        spi.unblockCompaction();
    }

    @Test
    void onWriteCompleteSkipsWhenInFlight() {
        // Arrange: block the compaction so the task stays in-flight
        spi.blockCompaction();
        WriteResult result = stubWriteResult();
        scheduler.onWriteComplete("table_a", result);
        scheduler.processTaskQueue();

        // The table is now in-flight
        assertThat(scheduler.isInFlight("table_a")).isTrue();

        // Act: try to enqueue again
        scheduler.onWriteComplete("table_a", result);

        // Assert: queue should be empty (second enqueue was skipped)
        assertThat(scheduler.queueSize()).isEqualTo(0);

        spi.unblockCompaction();
    }

    @Test
    void scanAllTablesEnqueuesBasedOnPriority() {
        spi.setStatus("table_a", MaintenanceStatus.reported("table_a", 10, 50, 1000L, 5, 15, 500L, 0));

        scheduler.scanAllTablesWithPriority(List.of("table_a"));
        assertThat(scheduler.queueSize()).isEqualTo(1);
    }

    @Test
    void processTaskQueueRespectsMaxConcurrency() throws Exception {
        spi.blockCompaction();

        // Enqueue 3 tasks
        scheduler.enqueueWithBackpressure(
            new MaintenanceTask("t1", TriggerPriority.THRESHOLD, Instant.now()));
        scheduler.enqueueWithBackpressure(
            new MaintenanceTask("t2", TriggerPriority.INTERVAL, Instant.now()));
        scheduler.enqueueWithBackpressure(
            new MaintenanceTask("t3", TriggerPriority.SCHEDULED_SCAN, Instant.now()));

        scheduler.processTaskQueue();

        // maxConcurrentTasks=2, so only 2 should be in-flight, 1 remains in queue
        int inFlightCount = 0;
        for (String name : List.of("t1", "t2", "t3")) {
            if (scheduler.isInFlight(name)) {
                inFlightCount++;
            }
        }
        assertThat(inFlightCount).isEqualTo(2);
        assertThat(scheduler.queueSize()).isEqualTo(1);

        spi.unblockCompaction();
    }

    @Test
    void repeatedPendingWritesCoalesceAndCompletedSlotsDrainTheRemainingTables() {
        spi.blockCompaction();
        var tables = List.of("busy_a", "busy_b", "pending", "other");
        try {
            scheduler.onWriteComplete("busy_a", stubWriteResult());
            scheduler.onWriteComplete("busy_b", stubWriteResult());
            for (int i = 0; i < 20; i++) {
                scheduler.onWriteComplete("pending", stubWriteResult());
            }
            assertThat(scheduler.queueSize()).isEqualTo(1);
            scheduler.onWriteComplete("other", stubWriteResult());
            assertThat(scheduler.queueSize()).isEqualTo(2);
            assertThat(scheduler.isInFlight("busy_a")).isTrue();
            assertThat(scheduler.isInFlight("busy_b")).isTrue();
        } finally {
            spi.unblockCompaction();
        }

        // No new write trigger or scan is supplied. A normal completion must fill each free slot.
        awaitDrained(tables, 4);
        assertThat(spi.compactionCalls.get()).isEqualTo(4);
        assertThat(tables).allMatch(table -> spi.callsFor(table) == 1);
    }

    @Test
    void pendingCompactionPromotionPreservesSeparatePolicyCycleAndOtherReadyTables() throws Exception {
        spi.scheduledDue = true;
        spi.blockCompaction();
        var now = Instant.now();
        try {
            scheduler.enqueueWithBackpressure(new MaintenanceTask("shared", TriggerPriority.INTERVAL, now));
            scheduler.enqueueWithBackpressure(new MaintenanceTask("shared", TriggerPriority.THRESHOLD, now));
            scheduler.enqueueWithBackpressure(new MaintenanceTask("shared", TriggerPriority.SCHEDULED_SCAN, now));
            scheduler.enqueueWithBackpressure(new MaintenanceTask("independent", TriggerPriority.INTERVAL, now));
            // The two compaction triggers share one pending request; the full policy cycle remains distinct.
            assertThat(scheduler.queueSize()).isEqualTo(3);

            scheduler.processTaskQueue();

            assertThat(scheduler.isInFlight("shared")).isTrue();
            assertThat(scheduler.isInFlight("independent")).isTrue();
            assertThat(scheduler.queueSize()).isEqualTo(1);
            assertThat(spi.scheduledCycle.getCount()).isOne();
        } finally {
            spi.unblockCompaction();
        }

        assertThat(spi.scheduledCycle.await(5, TimeUnit.SECONDS)).isTrue();
        awaitDrained(List.of("shared", "independent"), 2);
        assertThat(spi.compactionCalls.get()).isEqualTo(2);
        assertThat(spi.callsFor("shared")).isOne();
        assertThat(spi.callsFor("independent")).isOne();
    }

    private void awaitDrained(List<String> tables, int expectedCalls) {
        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            while ((spi.compactionCalls.get() < expectedCalls || scheduler.queueSize() != 0
                    || tables.stream().anyMatch(scheduler::isInFlight))
                    && !Thread.currentThread().isInterrupted()) {
                Thread.yield();
            }
            assertThat(scheduler.queueSize()).isZero();
            assertThat(tables).noneMatch(scheduler::isInFlight);
        });
    }

    @Test
    void enqueueWithBackpressureReplacesLowestPriority() {
        MaintenanceConfig smallQueueConfig = new MaintenanceConfig(
            Duration.ofMillis(1), Duration.ofHours(6), Duration.ofHours(12),
            Duration.ofMillis(1), Duration.ofHours(24),
            5, 10, Duration.ofDays(3), Duration.ofDays(7), 100,
            2, 2, 2, Duration.ofSeconds(5));
        MaintenanceScheduler smallScheduler = new MaintenanceScheduler(spi, smallQueueConfig);

        try {
            // Fill queue to capacity
            smallScheduler.enqueueWithBackpressure(
                new MaintenanceTask("t1", TriggerPriority.SCHEDULED_SCAN, Instant.now()));
            smallScheduler.enqueueWithBackpressure(
                new MaintenanceTask("t2", TriggerPriority.SCHEDULED_SCAN, Instant.now()));
            assertThat(smallScheduler.queueSize()).isEqualTo(2);

            // Enqueue higher priority task — should replace one SCHEDULED_SCAN
            smallScheduler.enqueueWithBackpressure(
                new MaintenanceTask("t3", TriggerPriority.THRESHOLD, Instant.now()));
            assertThat(smallScheduler.queueSize()).isEqualTo(2);
        } finally {
            smallScheduler.close();
        }
    }

    @Test
    void concurrentOnWriteCompleteDoesNotCorruptState() throws Exception {
        // Block compaction so tasks stay in-flight or in queue (observable state)
        spi.blockCompaction();
        // Use a config with large enough queue and concurrency for all tasks
        MaintenanceConfig largeQueueConfig = new MaintenanceConfig(
            Duration.ofMillis(1), Duration.ofHours(6), Duration.ofHours(12),
            Duration.ofMillis(1), Duration.ofHours(24),
            5, 10, Duration.ofDays(3), Duration.ofDays(7), 100,
            2, 16, 16, Duration.ofSeconds(5));
        MaintenanceScheduler largeScheduler = new MaintenanceScheduler(spi, largeQueueConfig);

        try {
            int threadCount = 8;
            ExecutorService executor = Executors.newFixedThreadPool(threadCount);
            CountDownLatch startLatch = new CountDownLatch(1);
            CountDownLatch doneLatch = new CountDownLatch(threadCount);

            WriteResult result = stubWriteResult();

            // Each thread writes to a different table
            for (int i = 0; i < threadCount; i++) {
                int idx = i;
                executor.submit(() -> {
                    try {
                        startLatch.await();
                        largeScheduler.onWriteComplete("table_" + idx, result);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        doneLatch.countDown();
                    }
                });
            }

            startLatch.countDown();
            doneLatch.await(5, TimeUnit.SECONDS);
            executor.shutdown();

            // All 8 distinct tables should be dispatched without corruption.
            // With immediate dispatch, tasks are either in-flight or still queued.
            int total = largeScheduler.queueSize();
            for (int i = 0; i < threadCount; i++) {
                if (largeScheduler.isInFlight("table_" + i)) {
                    total++;
                }
            }
            assertThat(total).isEqualTo(threadCount);
        } finally {
            spi.unblockCompaction();
            largeScheduler.close();
        }
    }

    @Test
    void blockedStatusProbeCannotBlockWritesAndCannotEnqueueAfterInterveningCompaction() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        StubTableMaintenance delayed = new StubTableMaintenance() {
            @Override
            public MaintenanceStatus getMaintenanceStatus(String table) {
                entered.countDown();
                try {
                    if (!release.await(10, TimeUnit.SECONDS)) throw new AssertionError("Probe did not resume");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                return MaintenanceStatus.reported(table, 1, 50, 1000L, 5, 15, 500L, 0);
            }
        };
        var executor = Executors.newFixedThreadPool(2);
        try (MaintenanceScheduler separate = new MaintenanceScheduler(delayed, config)) {
            var scan = executor.submit(() -> separate.scanAllTablesWithPriority(List.of("observed")));
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                executor.submit(() -> {
                    separate.onWriteComplete("other", stubWriteResult());
                    separate.onWriteComplete("observed", stubWriteResult());
                }).get(5, TimeUnit.SECONDS);
                awaitIdle(separate, "observed");
                assertThat(delayed.callsFor("observed")).isOne();
            } finally {
                release.countDown();
            }
            scan.get(5, TimeUnit.SECONDS);
            assertThat(separate.queueSize()).isZero();
            awaitIdle(separate, "other");
            assertThat(delayed.callsFor("other")).isOne();
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void unavailableTableDoesNotPreventAnotherTablesScheduledPolicyCycle() throws Exception {
        StubTableMaintenance partial = new StubTableMaintenance() {
            @Override
            public MaintenanceStatus getMaintenanceStatus(String table) {
                if (table.equals("unavailable")) throw new IllegalStateException("Catalog offline");
                return super.getMaintenanceStatus(table);
            }
        };
        partial.scheduledDue = true;
        try (MaintenanceScheduler separate = new MaintenanceScheduler(partial, config)) {
            separate.scanAllTablesWithPriority(List.of("unavailable", "available"));
            assertThat(separate.queueSize()).isOne();
            separate.processTaskQueue();
            assertThat(partial.scheduledCycle.await(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void scheduledDueTriggersThePolicyCycle() throws Exception {
        spi.scheduledDue = true;

        scheduler.scanAllTablesWithPriority(List.of("table_due"));
        scheduler.processTaskQueue();

        assertThat(spi.scheduledCycle.await(5, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void scheduledNotDueDoesNotEnqueueWithoutThresholdPressure() {
        spi.scheduledDue = false;

        scheduler.scanAllTablesWithPriority(List.of("table_idle"));

        assertThat(scheduler.queueSize()).isZero();
    }

    @Test
    void unknownMetricsDoNotTriggerAReportedZeroThreshold() {
        MaintenanceConfig zeroThreshold = new MaintenanceConfig(
                Duration.ofHours(1), Duration.ofHours(6), Duration.ofHours(12),
                Duration.ofHours(1), Duration.ofHours(24), 0, 0,
                Duration.ofDays(3), Duration.ofDays(7), 100, 2, 2, 4, Duration.ofSeconds(5));
        try (MaintenanceScheduler separate = new MaintenanceScheduler(spi, zeroThreshold)) {
            spi.setStatus("unknown", MaintenanceStatus.unavailable("unknown"));
            spi.setStatus("measured", MaintenanceStatus.reported("measured", 0, 0, 0, 0, 0, 0, 0));
            separate.scanAllTablesWithPriority(List.of("unknown"));
            assertThat(separate.queueSize()).isZero();
            separate.scanAllTablesWithPriority(List.of("measured"));
            assertThat(separate.queueSize()).isEqualTo(1);
        }
    }

    @Test
    void skippedCompactionDoesNotAdvanceSuccessfulCompactionCooldown() {
        try (MaintenanceScheduler separate = new MaintenanceScheduler(spi, MaintenanceConfig.defaults())) {
            spi.skipCompaction = true;
            separate.onWriteComplete("table", stubWriteResult());
            awaitIdle(separate, "table");
            assertThat(spi.compactionCalls.get()).isEqualTo(1);
            spi.skipCompaction = false;
            separate.onWriteComplete("table", stubWriteResult());
            awaitIdle(separate, "table");
            assertThat(spi.compactionCalls.get()).isEqualTo(2);
            separate.onWriteComplete("table", stubWriteResult());
            assertThat(separate.isInFlight("table")).isFalse();
            assertThat(spi.compactionCalls.get()).isEqualTo(2);
        }
    }

    @Test
    void retentionOnlyPolicyCycleDoesNotAdvanceCompactionCooldown() {
        try (MaintenanceScheduler separate = new MaintenanceScheduler(spi, MaintenanceConfig.defaults())) {
            spi.scheduledDue = true;
            spi.cycleOutcome = ScheduledMaintenanceOutcome.OTHER_OPERATION_COMPLETED;
            separate.scanAllTablesWithPriority(List.of("table"));
            separate.processTaskQueue();
            awaitIdle(separate, "table");
            assertThat(spi.compactionCalls.get()).isZero();
            separate.onWriteComplete("table", stubWriteResult());
            awaitIdle(separate, "table");
            assertThat(spi.compactionCalls.get()).isEqualTo(1);
        }
    }

    private static void awaitIdle(MaintenanceScheduler scheduler, String table) {
        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
            while (scheduler.isInFlight(table) && !Thread.currentThread().isInterrupted()) {
                Thread.yield();
            }
            assertThat(scheduler.isInFlight(table)).isFalse();
        });
    }

    @Test
    void periodicScanPassesFilteredPageAndStopsLateLeaderObservation() throws Exception {
        var cursor = java.util.UUID.randomUUID();
        var arrived = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var returned = new CountDownLatch(1);
        spi.scheduledDue = true;
        scheduler.startPeriodicScan((after, limit) -> {
            if (after.isEmpty()) return new MaintenanceTableSource.Page(List.of(), java.util.Optional.of(cursor));
            if (!after.get().equals(cursor)) throw new AssertionError("wrong cursor");
            arrived.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            returned.countDown();
            return new MaintenanceTableSource.Page(List.of("stale"), java.util.Optional.empty());
        });
        try {
            assertThat(arrived.await(5, TimeUnit.SECONDS)).isTrue();
            scheduler.stopPeriodicScan();
            var nextLeader = new CountDownLatch(1);
            scheduler.startPeriodicScan((after, limit) -> {
                nextLeader.countDown();
                return new MaintenanceTableSource.Page(List.of(), java.util.Optional.empty());
            });
            release.countDown();
            assertThat(returned.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(nextLeader.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(spi.scheduledCycle.getCount()).isEqualTo(1);
            assertThat(scheduler.queueSize()).isZero();
        } finally {
            release.countDown();
        }
    }

    @Test
    void periodicScanStartStopIsRepeatableAcrossLeaderFlaps() {
        MaintenanceConfig longScan = new MaintenanceConfig(
            Duration.ofMillis(1), Duration.ofHours(6), Duration.ofHours(12),
            Duration.ofHours(1), Duration.ofHours(24),
            5, 10, Duration.ofDays(3), Duration.ofDays(7), 100,
            2, 2, 4, Duration.ofSeconds(5));
        MaintenanceScheduler leaderGated = new MaintenanceScheduler(spi, longScan);
        try {
            leaderGated.startPeriodicScan((after, limit) -> new MaintenanceTableSource.Page(List.of(), java.util.Optional.empty()));
            assertThat(leaderGated.isPeriodicScanRunning()).isTrue();

            leaderGated.stopPeriodicScan();
            assertThat(leaderGated.isPeriodicScanRunning()).isFalse();

            leaderGated.startPeriodicScan((after, limit) -> new MaintenanceTableSource.Page(List.of(), java.util.Optional.empty()));
            assertThat(leaderGated.isPeriodicScanRunning()).isTrue();
        } finally {
            leaderGated.close();
        }
    }

    @Test
    void onWriteCompleteSkipsDuplicateWhenInFlight() {
        // Arrange: block compaction so the task stays in-flight
        spi.blockCompaction();
        WriteResult result = stubWriteResult();

        // onWriteComplete now enqueues AND processes, so the task moves to in-flight
        scheduler.onWriteComplete("dup_table", result);
        assertThat(scheduler.isInFlight("dup_table")).isTrue();
        assertThat(scheduler.queueSize()).isEqualTo(0);

        // Second onWriteComplete for same table should be skipped (in-flight guard)
        scheduler.onWriteComplete("dup_table", result);
        assertThat(scheduler.queueSize()).isEqualTo(0);

        spi.unblockCompaction();
    }

    private static WriteResult stubWriteResult() {
        return new WriteResult("test_table", 100L, 1, 0, 0, Instant.now());
    }

    // --- Stub SPI ---

    private static class StubTableMaintenance implements TableMaintenance {

        private final ConcurrentHashMap<String, MaintenanceStatus> statuses = new ConcurrentHashMap<>();
        private final CountDownLatch scheduledCycle = new CountDownLatch(1);
        private volatile CountDownLatch compactionGate;
        private volatile boolean scheduledDue;
        private volatile boolean skipCompaction;
        private final AtomicInteger compactionCalls = new AtomicInteger();
        private final ConcurrentHashMap<String, AtomicInteger> callsByTable = new ConcurrentHashMap<>();
        private volatile ScheduledMaintenanceOutcome cycleOutcome = ScheduledMaintenanceOutcome.OTHER_OPERATION_COMPLETED;

        void blockCompaction() {
            compactionGate = new CountDownLatch(1);
        }

        void unblockCompaction() {
            CountDownLatch gate = compactionGate;
            if (gate != null) {
                gate.countDown();
            }
        }

        void setStatus(String tableName, MaintenanceStatus status) {
            statuses.put(tableName, status);
        }

        int callsFor(String tableName) {
            var calls = callsByTable.get(tableName);
            return calls == null ? 0 : calls.get();
        }

        @Override
        public CompletableFuture<CompactionResult> compactAsync(String tableName) {
            compactionCalls.incrementAndGet();
            callsByTable.computeIfAbsent(tableName, ignored -> new AtomicInteger()).incrementAndGet();
            if (skipCompaction) {
                return CompletableFuture.completedFuture(CompactionResult.skipped(tableName));
            }
            CountDownLatch gate = compactionGate;
            if (gate != null) {
                return CompletableFuture.supplyAsync(() -> {
                    try {
                        gate.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return CompactionResult.completed(tableName, 5, 1, 1000L);
                });
            }
            return CompletableFuture.completedFuture(
                CompactionResult.completed(tableName, 5, 1, 1000L));
        }

        @Override
        public CompletableFuture<OrphanCleanupResult> cleanOrphansAsync(String tableName, Duration olderThan) {
            return CompletableFuture.completedFuture(
                OrphanCleanupResult.completed(tableName, 0, 0L));
        }

        @Override
        public CompletableFuture<SnapshotExpirationResult> expireSnapshotsAsync(String tableName, Duration olderThan) {
            return CompletableFuture.completedFuture(
                SnapshotExpirationResult.completed(tableName, 0));
        }

        @Override
        public MaintenanceStatus getMaintenanceStatus(String tableName) {
            return statuses.getOrDefault(tableName, MaintenanceStatus.reported(tableName, 0, 10, 500L, 3, 0, 0L, 0));
        }

        @Override
        public boolean isScheduledMaintenanceDue(String tableName) {
            return scheduledDue;
        }

        @Override
        public CompletableFuture<ScheduledMaintenanceOutcome> runScheduledMaintenanceAsync(String tableName) {
            if (!scheduledDue) {
                return TableMaintenance.super.runScheduledMaintenanceAsync(tableName);
            }
            scheduledCycle.countDown();
            return CompletableFuture.completedFuture(cycleOutcome);
        }
    }
}
