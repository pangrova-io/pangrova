package org.pangrova.worker.task;

import org.pangrova.protocol.rest.task.TaskReportEvidence;

import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.worker.enums.TaskState;
import org.pangrova.worker.task.state.TaskStateTransitions;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.pangrova.worker.resource.memory.TaskMemoryPool;
import org.pangrova.shuffle.api.ShuffleServerHandle;
import org.pangrova.common.concurrency.ThreadSafe;

/**
 * Mutable execution state for a running task, tracked via atomics.
 * Separated from immutable task metadata ({@link TaskInfo}) to enforce
 * the immutability contract for metadata fields (§6) while providing
 * thread-safe mutable state for execution tracking.
 *
 * <p>Concurrency strategy: all fields are atomic — no external
 * synchronization required. CAS on executorHandle prevents
 * double-release at the JNI boundary.</p>
 */
@ThreadSafe
final class TaskExecutionState {

    // Signaled exactly once when the task enters a terminal state.
    private final CountDownLatch terminalLatch = new CountDownLatch(1);

    private final AtomicReference<TaskState> state =
            new AtomicReference<>(TaskState.RECEIVED);
    private final AtomicLong executorHandle = new AtomicLong(0);
    private final AtomicReference<CompletableFuture<TaskReportEvidence>> executorRelease =
            new AtomicReference<>();
    private final AtomicReference<CompletableFuture<Void>> resourcesRelease =
            new AtomicReference<>();
    // Store the actual JNI release return before parsing/statistics allocation.
    // A failed post-release Java allocation must not lose the already-erased
    // Native owner's only receipt or attempt an unknown-handle release again.
    private volatile byte[] stagedExecutorReleaseReceipt;
    private final java.util.concurrent.atomic.AtomicBoolean cancellationReported =
            new java.util.concurrent.atomic.AtomicBoolean(false);
    // Owns the task's single running observation so a metric +1 can never be paired twice.
    private final java.util.concurrent.atomic.AtomicBoolean runningObservation =
            new java.util.concurrent.atomic.AtomicBoolean(false);
    private final AtomicLong reportSequence = new AtomicLong(0);

    /** Wall-clock instant when the task first transitioned to a terminal
     * state (FINISHED/FAILED/CANCELLED). 0 means not-yet-terminal. Used by
     * the cleanup scheduler to apply retention against terminal age, not
     * against task start time. */
    private final AtomicLong terminalEpochMillis = new AtomicLong(0);

    // Resource accounting
    private final AtomicLong preNativeReadBytes = new AtomicLong(0);

    void setPreNativeReadBytes(long bytes) {
        if (bytes < 0) throw new IllegalArgumentException("Worker read usage must not be negative");
        preNativeReadBytes.accumulateAndGet(bytes, Math::max);
    }

    long preNativeReadBytes() { return preNativeReadBytes.get(); }
    private final AtomicReference<TaskMemoryPool> taskMemoryPool = new AtomicReference<>();

    // Output stats
    private final AtomicLong outputBatches = new AtomicLong(0);
    private final AtomicLong outputBytes = new AtomicLong(0);

    // Original writer commit metadata, transferred after actual executor join.
    private final AtomicReference<byte[]> commitMetadata = new AtomicReference<>();

    // Worker-JVM staged fragments captured before the backend handle is released.
    private final AtomicReference<java.util.List<byte[]>> terminalCommitFragments =
            new AtomicReference<>(java.util.List.of());

    // Canonical v2 TaskReport captured before the native handle is released.
    private final AtomicReference<TaskReportEvidence> initialTerminalReport = new AtomicReference<>();

    // Canonical v2 NativeTaskStats captured before the native handle is released.
    private final AtomicReference<NativeTaskStats> terminalTaskStats = new AtomicReference<>();

    // Per-task shuffle server port (set by TaskLifecycleManager.startShuffleViaSpi)
    private final AtomicLong shufflePort = new AtomicLong(0);
    private volatile byte[] stagedCreationRecoveryReceipt;
    private final AtomicReference<ShuffleServerHandle> shuffleServerHandle =
            new AtomicReference<>();

    // --- State machine ---

    TaskState getState() { return state.get(); }

    boolean compareAndSetState(TaskState expected, TaskState update) {
        boolean ok = state.compareAndSet(expected, update);
        if (ok && TaskStateTransitions.isTerminal(update)) {
            if (update != TaskState.FINISHED) commitMetadata.set(null);
            // Record terminal time on first successful transition to a terminal state.
            terminalEpochMillis.compareAndSet(0L, System.currentTimeMillis());
            terminalLatch.countDown();
        }
        return ok;
    }

    /**
     * Blocks until the task enters a terminal state or timeout expires.
     * @return true if terminal state reached, false if timed out.
     */
    boolean awaitTerminal(long timeout, TimeUnit unit) throws InterruptedException {
        return terminalLatch.await(timeout, unit);
    }

    /** Returns terminal-time as Instant, or null if not yet terminal. */
    java.time.Instant terminalTime() {
        long t = terminalEpochMillis.get();
        return t == 0L ? null : java.time.Instant.ofEpochMilli(t);
    }

    // --- Executor handle (CAS for double-release prevention) ---

    long executorHandle() { return executorHandle.get(); }

    void setExecutorHandle(long handle) { executorHandle.set(handle); }

    byte[] stagedCreationRecoveryReceipt() { return stagedCreationRecoveryReceipt; }
    void stageCreationRecoveryReceipt(byte[] receipt) { stagedCreationRecoveryReceipt = receipt; }

    boolean compareAndSetExecutorHandle(long expected, long update) {
        return executorHandle.compareAndSet(expected, update);
    }

    CompletableFuture<TaskReportEvidence> claimExecutorRelease(
            CompletableFuture<TaskReportEvidence> candidate) {
        return claimRelease(executorRelease, candidate);
    }

    // A release claim can explain rejected JNI entry, but is never evidence of physical drain.
    boolean hasExecutorReleaseOwner() {
        var release = executorRelease.get();
        return release != null && !release.isCompletedExceptionally();
    }

    boolean releasingResources() {
        var release = resourcesRelease.get();
        return release != null && !release.isDone();
    }

    TaskReportEvidence executorReleaseReceipt() {
        var release = executorRelease.get();
        return release == null ? null : release.join();
    }

    CompletableFuture<Void> claimResourcesRelease(CompletableFuture<Void> candidate) {
        return claimRelease(resourcesRelease, candidate);
    }

    byte[] stagedExecutorReleaseReceipt() { return stagedExecutorReleaseReceipt; }
    void stageExecutorReleaseReceipt(byte[] receipt) { stagedExecutorReleaseReceipt = receipt; }
    boolean resourcesReleased() {
        var release = resourcesRelease.get();
        return release != null && release.isDone() && !release.isCompletedExceptionally();
    }

    private static <T> CompletableFuture<T> claimRelease(
            AtomicReference<CompletableFuture<T>> slot,
            CompletableFuture<T> candidate) {
        while (true) {
            CompletableFuture<T> current = slot.get();
            if (current != null && !current.isCompletedExceptionally()) {
                return current;
            }
            if (slot.compareAndSet(current, candidate)) {
                return candidate;
            }
        }
    }

    boolean markCancellationReported() {
        return cancellationReported.compareAndSet(false, true);
    }

    // --- Running observation (exactly-once metric pairing) ---

    /** Claims this task's single running observation; false when already claimed or released. */
    boolean claimRunningObservation() {
        return runningObservation.compareAndSet(false, true);
    }

    /** Releases the claim; true only for the caller that owned it. */
    boolean releaseRunningObservation() {
        return runningObservation.compareAndSet(true, false);
    }

    // --- Report sequencing ---

    long nextReportSequence() { return reportSequence.incrementAndGet(); }

    // --- Resource accounting ---

    TaskMemoryPool taskMemoryPool() { return taskMemoryPool.get(); }

    void setTaskMemoryPool(TaskMemoryPool pool) { taskMemoryPool.set(pool); }

    // --- Output stats ---

    long outputBatches() { return outputBatches.get(); }

    void addOutputBatches(long count) { outputBatches.addAndGet(count); }

    long outputBytes() { return outputBytes.get(); }

    void addOutputBytes(long bytes) { outputBytes.addAndGet(bytes); }

    // --- Write commit metadata ---

    byte[] commitMetadata() {
        byte[] metadata = commitMetadata.get();
        return metadata == null ? null : metadata.clone();
    }

    /** Identical release retry is harmless; an original fragment can never be replaced. */
    void setCommitMetadata(byte[] metadata) {
        if (metadata == null || metadata.length == 0 || unsuccessful(state.get())) return;
        byte[] owned = metadata.clone();
        if (!commitMetadata.compareAndSet(null, owned)) {
            byte[] previous = commitMetadata.get();
            if (!unsuccessful(state.get()) && !java.util.Arrays.equals(previous, owned)) {
                throw new IllegalStateException("Task already owns different original commit metadata");
            }
        }
        if (unsuccessful(state.get())) commitMetadata.set(null);
    }

    private static boolean unsuccessful(TaskState state) {
        return state == TaskState.CANCELLING || state == TaskState.CANCELLED || state == TaskState.FAILED;
    }

    // --- Canonical terminal status ---

    TaskReportEvidence terminalTaskEvidence() {
        var release = executorRelease.get();
        if (release != null && release.isDone() && !release.isCompletedExceptionally()) {
            var receipt = release.join();
            if (receipt != null) return receipt;
        }
        return initialTerminalReport.get();
    }

    TaskReportEvidence initialTerminalTaskEvidence() {
        return initialTerminalReport.get();
    }

    void setTerminalTaskEvidence(TaskReportEvidence status) {
        initialTerminalReport.compareAndSet(null, status);
    }

    NativeTaskStats terminalTaskStats() {
        return terminalTaskStats.get();
    }

    void setTerminalTaskStats(NativeTaskStats stats) {
        terminalTaskStats.compareAndSet(null, stats);
    }

    java.util.List<byte[]> terminalCommitFragments() {
        return terminalCommitFragments.get().stream().map(byte[]::clone).toList();
    }

    void setTerminalCommitFragments(java.util.List<byte[]> fragments) {
        terminalCommitFragments.set(fragments == null
                ? java.util.List.of()
                : fragments.stream().map(byte[]::clone).toList());
    }

    void setReleasedTaskStats(NativeTaskStats stats) {
        terminalTaskStats.set(stats);
    }

    // --- Shuffle port ---

    int shufflePort() { return (int) shufflePort.get(); }

    void setShufflePort(int port) { shufflePort.set(port); }

    ShuffleServerHandle shuffleServerHandle() { return shuffleServerHandle.get(); }

    void setShuffleServerHandle(ShuffleServerHandle handle) {
        shuffleServerHandle.set(handle);
        shufflePort.set(handle == null ? 0 : handle.port());
    }
}
