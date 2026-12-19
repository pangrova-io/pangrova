package org.pangrova.table.maintenance;

import org.pangrova.table.maintenance.enums.TriggerPriority;

import org.pangrova.table.api.maintenance.MaintenanceStatus;
import org.pangrova.table.api.ownership.TableControlStore;
import org.pangrova.table.api.maintenance.MaintenanceTableSource;
import org.pangrova.table.api.enums.ScheduledMaintenanceOutcome;
import org.pangrova.table.api.maintenance.TableMaintenance;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.connector.api.write.WriteResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Comparator;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Unified priority trigger model with global concurrency control.
 * Manages compaction scheduling via priority queue and semaphore-based throttling.
 *
 * <p>Concurrency strategy: a single monitor lock ({@code lock}) guards all
 * check-then-act sequences that span multiple ConcurrentHashMap instances
 * ({@code inFlightTasks}, {@code lastCompactionTime}) and the task queue.
 * Individual map reads outside the lock are safe because ConcurrentHashMap
 * provides volatile-read semantics, but any compound operation (read-then-write
 * or read-from-A-then-write-to-B) must hold the lock.</p>
 */
@ThreadSafe
public class MaintenanceScheduler implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(MaintenanceScheduler.class);
    private static final long CLOSE_TIMEOUT_MS = 5_000;
    private static final Comparator<MaintenanceTask> READY_ORDER = Comparator
            .comparing(MaintenanceTask::priority).thenComparing(MaintenanceTask::createdAt);

    private final TableMaintenance maintenance;
    private final MaintenanceConfig config;
    private final Semaphore concurrencyLimiter;
    private final PriorityBlockingQueue<MaintenanceTask> taskQueue;
    private final ConcurrentHashMap<String, Instant> lastCompactionTime;
    private final ConcurrentHashMap<String, RunningMaintenance> inFlightTasks;
    private final ConcurrentHashMap<String, java.util.concurrent.locks.ReentrantLock> tableMaintenanceLocks;
    private final ExecutorService taskExecutor;
    private final ScheduledExecutorService scanScheduler;
    // A timer never executes physical maintenance or releases its owner slot.
    private final ScheduledExecutorService deadlines;
    private volatile boolean running = true;
    // Swapping this identity fences observations from an old leader-local scan.
    private PeriodicScan periodicScan;

    /** Monitor lock protecting cross-map check-then-act operations. */
    private final Object lock = new Object();

    /** Creates a scheduler that drives maintenance tasks through the given SPI. */
    public MaintenanceScheduler(TableMaintenance maintenance, MaintenanceConfig config) {
        this.maintenance = maintenance;
        this.config = config;
        this.concurrencyLimiter = new Semaphore(config.maxConcurrentTasks());
        this.taskQueue = new PriorityBlockingQueue<>(config.taskQueueCapacity());
        this.lastCompactionTime = new ConcurrentHashMap<>();
        this.inFlightTasks = new ConcurrentHashMap<>();
        this.tableMaintenanceLocks = new ConcurrentHashMap<>();
        this.taskExecutor = ManagedExecutorFactory.newFixedThreadPool(
            "maintenance-scheduler", config.threads() + 1);
        this.scanScheduler = ManagedExecutorFactory.newSingleThreadScheduledExecutor(
            "maintenance-scan");
        this.deadlines = ManagedExecutorFactory.newSingleThreadScheduledExecutor("maintenance-deadline");
    }

    /**
     * Called after each write completes. Enqueues INTERVAL task if cooldown elapsed.
     *
     * <p>Synchronized to make the isInFlight + isIntervalElapsed + enqueue sequence atomic.</p>
     */
    public void onWriteComplete(String tableName, WriteResult result) {
        synchronized (lock) {
            if (!running || isInFlightUnsafe(tableName)) {
                return;
            }
            if (!isIntervalElapsed(tableName, config.compactionInterval())) {
                return;
            }
            enqueueWithBackpressureUnsafe(
                new MaintenanceTask(tableName, TriggerPriority.INTERVAL, Instant.now()));
        }
        // Dispatch immediately so write-triggered tasks don't wait for the next periodic scan.
        processTaskQueue();
    }

    /**
     * Periodic scan: evaluate priority for each table and enqueue if needed.
     *
     * <p>Connector and policy lookups can block on remote I/O. They are advisory and must
     * never hold the scheduler lock. Recheck table ownership and completed compaction
     * before admitting the observation; the executor retains its normal policy checks.</p>
     */
    public void scanAllTablesWithPriority(Collection<String> tableNames) {
        for (String tableName : tableNames) {
            if (!scanTable(tableName, null)) return;
        }
    }

    /** False means retain this candidate (backpressure), or abandon an obsolete scan. */
    private boolean scanTable(String tableName, PeriodicScan scan) {
        Instant lastCompleted;
        synchronized (lock) {
            if (!running || (scan != null && periodicScan != scan)) return false;
            if (isInFlightUnsafe(tableName)) return true;
            if (scan != null && taskQueue.size() >= config.taskQueueCapacity()) return false;
            lastCompleted = lastCompactionTime.get(tableName);
        }
        TriggerPriority priority;
        try {
            priority = evaluatePriority(tableName);
        } catch (RuntimeException failure) {
            if (Thread.currentThread().isInterrupted()) return false;
            LOG.warn("event=maintenance_probe_failed table={}", tableName, failure);
            return true;
        }
        if (priority == null) return true;
        synchronized (lock) {
            if (!running || (scan != null && periodicScan != scan)) return false;
            if (isInFlightUnsafe(tableName) || !Objects.equals(lastCompleted, lastCompactionTime.get(tableName))) {
                return true;
            }
            if (scan != null && taskQueue.size() >= config.taskQueueCapacity()) return false;
            enqueueWithBackpressureUnsafe(new MaintenanceTask(tableName, priority, Instant.now()));
            return true;
        }
    }

    /**
     * Enqueue with backpressure: replace lowest priority if queue is full.
     *
     * <p>Acquires the lock to ensure the size-check + offer/replace is atomic.</p>
     */
    public void enqueueWithBackpressure(MaintenanceTask task) {
        synchronized (lock) {
            if (running) enqueueWithBackpressureUnsafe(task);
        }
    }

    /**
     * Process tasks from queue respecting concurrency limits.
     *
     * <p>The semaphore acquire + queue poll + inFlightTasks put sequence is
     * protected by the lock to prevent duplicate task submission.</p>
     */
    public void processTaskQueue() {
        while (running && !taskQueue.isEmpty()) {
            if (!concurrencyLimiter.tryAcquire()) {
                break;
            }
            synchronized (lock) {
                if (!running) {
                    concurrencyLimiter.release();
                    break;
                }
                MaintenanceTask task = pollReadyTaskUnsafe();
                if (task == null) {
                    concurrencyLimiter.release();
                    break;
                }
                var execution = new RunningMaintenance(task);
                inFlightTasks.put(task.tableName(), execution);
                taskExecutor.execute(() -> ExecutorDrain.runOwned(taskExecutor, () -> executeTask(execution)));
            }
        }
    }

    /**
     * Starts a periodic scan thread that discovers tables needing maintenance
     * and submits maintenance tasks. The scan runs at the configured compaction
     * scan interval.
     *
     * @param tableSource provides the set of managed tables to scan
     */
    public void startPeriodicScan(MaintenanceTableSource tableSource) {
        synchronized (lock) {
            if (!running) return;
            stopPeriodicScan();
            periodicScan = new PeriodicScan(Objects.requireNonNull(tableSource, "tableSource"));
            periodicScan.schedule(config.compactionScanInterval().toMillis());
        }
    }

    /** Stops further discovery, including the publication of observations still blocked in I/O. */
    public void stopPeriodicScan() {
        synchronized (lock) {
            if (periodicScan != null) {
                periodicScan.future.cancel(false);
                periodicScan = null;
                taskQueue.removeIf(task -> task.priority() == TriggerPriority.SCHEDULED_SCAN);
                inFlightTasks.values().stream().filter(execution ->
                        execution.task.priority() == TriggerPriority.SCHEDULED_SCAN)
                        .forEach(RunningMaintenance::requestStop);
            }
        }
    }

    public boolean isPeriodicScanRunning() {
        synchronized (lock) {
            return periodicScan != null && !periodicScan.future.isDone();
        }
    }

    /** Only the single scan thread mutates cursor, page and index. No catalog I/O holds lock. */
    private final class PeriodicScan implements Runnable {
        private final MaintenanceTableSource source;
        private Optional<UUID> cursor = Optional.empty();
        private MaintenanceTableSource.Page page;
        private int index;
        private ScheduledFuture<?> future;

        private PeriodicScan(MaintenanceTableSource source) { this.source = source; }

        private void schedule(long delayMs) {
            synchronized (lock) {
                if (running && periodicScan == this) {
                    future = scanScheduler.schedule(() -> ExecutorDrain.runOwned(scanScheduler, this),
                            delayMs, TimeUnit.MILLISECONDS);
                }
            }
        }

        @Override
        public void run() {
            long intervalMs = config.compactionScanInterval().toMillis();
            long delayMs = intervalMs;
            try {
                if (page == null) {
                    int limit = Math.min(config.taskQueueCapacity(), TableControlStore.MAX_PAGE_SIZE);
                    var result = source.scanAfter(cursor, limit);
                    if (result.candidates().size() > limit
                            || (cursor.isPresent() && result.nextAfter().isPresent()
                                && result.nextAfter().get().toString().compareTo(cursor.get().toString()) <= 0)) {
                        throw new IllegalArgumentException(
                                "Maintenance catalog page exceeded limit or failed to advance");
                    }
                    page = result;
                }
                while (index < page.candidates().size()) {
                    boolean admitted = scanTable(page.candidates().get(index), this);
                    processTaskQueue();
                    if (!admitted) {
                        delayMs = Math.min(1_000L, intervalMs);
                        return;
                    }
                    index++;
                }
                cursor = page.nextAfter();
                page = null;
                index = 0;
                if (cursor.isPresent()) delayMs = 0;
            } catch (RuntimeException e) {
                LOG.warn("event=periodic_scan_failed error={}", e.getMessage(), e);
            } finally {
                schedule(delayMs);
            }
        }
    }

    @Override
    public void close() {
        closeAndDrain(CLOSE_TIMEOUT_MS);
    }

    /** Seals admission and waits for actual task and scan exit, never future cancellation alone. */
    void closeAndDrain(long timeoutMillis) {
        if (timeoutMillis <= 0) throw new IllegalArgumentException("Maintenance drain timeout must be positive");
        synchronized (lock) {
            running = false;
            taskQueue.clear();
            stopPeriodicScan();
            inFlightTasks.values().forEach(RunningMaintenance::requestStop);
            taskExecutor.shutdown();
            deadlines.shutdownNow();
            scanScheduler.shutdownNow();
        }
        // A timed-out close preserves these exact executor owners for a later join.
        ResourceCloser.closeAll(null,
                () -> ExecutorDrain.shutdownAndAwait(taskExecutor, timeoutMillis),
                () -> ExecutorDrain.shutdownAndAwait(scanScheduler, timeoutMillis),
                () -> ExecutorDrain.shutdownAndAwait(deadlines, timeoutMillis));
    }

    /**
     * Thread-safe check whether a table has an in-flight maintenance task.
     * Safe for standalone reads (ConcurrentHashMap provides volatile semantics).
     */
    public boolean isInFlight(String tableName) {
        return inFlightTasks.containsKey(tableName);
    }

    public int queueSize() {
        return taskQueue.size();
    }

    // --- internal methods (caller must hold lock where noted) ---

    /** Must be called under {@code lock}. */
    private boolean isInFlightUnsafe(String tableName) {
        return inFlightTasks.containsKey(tableName);
    }

    private TriggerPriority evaluatePriority(String tableName) {
        MaintenanceStatus status = maintenance.getMaintenanceStatus(tableName);
        if (status.equalityDeleteFiles().isPresent()
                && status.equalityDeleteFiles().getAsLong() >= config.maxEqualityDeleteFiles()) {
            return TriggerPriority.THRESHOLD;
        }
        if (hasSmallFilesReady(tableName, status)) {
            return TriggerPriority.SCHEDULED_SCAN;
        }
        if (maintenance.isScheduledMaintenanceDue(tableName)) {
            return TriggerPriority.SCHEDULED_SCAN;
        }
        return null;
    }

    private boolean hasSmallFilesReady(String tableName, MaintenanceStatus status) {
        return status.smallFilesCount().isPresent()
            && status.smallFilesCount().getAsLong() >= config.minFilesToCompact()
            && isIntervalElapsed(tableName, config.compactionScanInterval());
    }

    private boolean isIntervalElapsed(String tableName, Duration interval) {
        Instant last = lastCompactionTime.get(tableName);
        return last == null || Instant.now().isAfter(last.plus(interval));
    }

    /** Must be called under {@code lock}. A queued table must not occupy two execution slots. */
    private MaintenanceTask pollReadyTaskUnsafe() {
        var next = taskQueue.stream()
                .filter(task -> !isInFlightUnsafe(task.tableName()))
                .min(READY_ORDER).orElse(null);
        if (next != null) taskQueue.remove(next);
        return next;
    }

    /** Must be called under {@code lock}. */
    private void enqueueWithBackpressureUnsafe(MaintenanceTask task) {
        var pending = taskQueue.stream()
                .filter(existing -> sameWork(existing, task))
                .findFirst().orElse(null);
        if (pending != null) {
            // THRESHOLD and INTERVAL both ask for compaction. Promote urgency, preserving queue age.
            if (task.priority().compareTo(pending.priority()) < 0) {
                taskQueue.remove(pending);
                taskQueue.offer(new MaintenanceTask(task.tableName(), task.priority(), pending.createdAt()));
            }
            return;
        }
        if (taskQueue.size() < config.taskQueueCapacity()) {
            taskQueue.offer(task);
            return;
        }
        replaceLowestPriority(task);
    }

    private static boolean sameWork(MaintenanceTask first, MaintenanceTask second) {
        // A periodic policy cycle is not interchangeable with write-triggered compaction.
        return first.tableName().equals(second.tableName())
                && ((first.priority() == TriggerPriority.SCHEDULED_SCAN)
                        == (second.priority() == TriggerPriority.SCHEDULED_SCAN));
    }

    /** Must be called under {@code lock}. */
    private void replaceLowestPriority(MaintenanceTask newTask) {
        MaintenanceTask lowest = taskQueue.stream()
            .max(READY_ORDER)
            .orElse(null);
        if (lowest != null && newTask.priority().ordinal() < lowest.priority().ordinal()) {
            taskQueue.remove(lowest);
            taskQueue.offer(newTask);
        }
    }

    /**
     * One executor callback is the sole actual local operation owner. Timeout
     * requests interruption, but does not release the table or concurrency slot.
     */
    private void executeTask(RunningMaintenance execution) {
        var task = execution.task;
        var tableLock = tableMaintenanceLocks.computeIfAbsent(task.tableName(),
                ignored -> new java.util.concurrent.locks.ReentrantLock());
        boolean locked = false;
        ScheduledFuture<?> timeout = null;
        try {
            execution.enter();
            execution.requireActive();
            timeout = deadlines.schedule(execution::requestStop,
                    config.taskTimeout().toNanos(), TimeUnit.NANOSECONDS);
            tableLock.lockInterruptibly();
            locked = true;
            execution.requireActive();
            ScheduledMaintenanceOutcome outcome = task.priority() == TriggerPriority.SCHEDULED_SCAN
                    ? maintenance.runScheduledMaintenance(task.tableName(), execution::requireActive)
                    : ScheduledMaintenanceOutcome.forCompaction(
                            maintenance.compact(task.tableName(), execution::requireActive).outcome());
            if (outcome == ScheduledMaintenanceOutcome.COMPACTION_COMPLETED) {
                synchronized (lock) {
                    lastCompactionTime.put(task.tableName(), Instant.now());
                }
            }
            LOG.info("event=maintenance_cycle_finished table={} priority={} outcome={}",
                    task.tableName(), task.priority(), outcome);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            LOG.info("event=maintenance_stop_requested table={}", task.tableName());
        } catch (RuntimeException failure) {
            LOG.warn("event=maintenance_failed table={} error={}", task.tableName(), failure.getMessage(), failure);
        } finally {
            // Disarm the timer before recycling this execution thread.
            execution.exit();
            if (timeout != null) timeout.cancel(false);
            if (locked) tableLock.unlock();
            synchronized (lock) {
                inFlightTasks.remove(task.tableName(), execution);
            }
            concurrencyLimiter.release();
            // Actual operation exit, including after a failure, is the only slot release.
            if (running) processTaskQueue();
        }
    }

    private final class RunningMaintenance {
        private final MaintenanceTask task;
        private Thread owner;
        private boolean stopped;
        private long startNanos;

        RunningMaintenance(MaintenanceTask task) { this.task = task; }

        synchronized void enter() {
            owner = Thread.currentThread();
            startNanos = System.nanoTime();
        }

        synchronized void requestStop() {
            stopped = true;
            if (owner != null) owner.interrupt();
        }

        synchronized void requireActive() {
            if (stopped || !running || Thread.currentThread().isInterrupted()
                    || System.nanoTime() - startNanos >= config.taskTimeout().toNanos()) {
                requestStop();
                throw new IllegalStateException("Maintenance execution reached its deadline or was stopped");
            }
        }

        synchronized void exit() {
            owner = null;
            // A stop request belongs to the exiting execution, not its next task.
            if (stopped) Thread.interrupted();
        }
    }

    /**
     * Returns the per-table maintenance lock. CDC writers should use tryLock()
     * to skip maintenance trigger if compaction is in progress.
     */
    public java.util.concurrent.locks.ReentrantLock getTableMaintenanceLock(String tableName) {
        return tableMaintenanceLocks.computeIfAbsent(tableName,
                k -> new java.util.concurrent.locks.ReentrantLock());
    }
}
