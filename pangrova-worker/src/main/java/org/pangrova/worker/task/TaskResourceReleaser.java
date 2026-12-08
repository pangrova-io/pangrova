package org.pangrova.worker.task;

import org.pangrova.protocol.rest.task.TaskReportEvidence;

import org.pangrova.worker.shuffle.NativeShuffleProducerRegistrar;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.Consumer;

/**
 * Releases task-scoped resources: shuffle producer registration, native executor, memory, and exchange client.
 * Extracted from {@link TaskLifecycleManager} to keep lifecycle orchestration focused on state
 * transitions.
 *
 * <p>Concurrent completion/error paths share one release future. Memory is released only after the
 * Native release call has joined the driver.</p>
 */
final class TaskResourceReleaser {

    private static final Logger LOG = LoggerFactory.getLogger(TaskResourceReleaser.class);

    private final NativeShuffleProducerRegistrar shuffleProducers;
    private final TaskManagerContext deps;
    private final Consumer<TaskInfo> memoryReleaser;

    /**
     * Creates the releaser with its collaborators.
     *
     * @param shuffleProducers shuffle transport used to stop per-executor servers
     * @param deps manager context providing the native task executor
     * @param memoryReleaser releases the task memory budget
     */
    TaskResourceReleaser(
            NativeShuffleProducerRegistrar shuffleProducers,
            TaskManagerContext deps,
            Consumer<TaskInfo> memoryReleaser) {
        this.shuffleProducers = shuffleProducers;
        this.deps = deps;
        this.memoryReleaser = memoryReleaser;
    }

    /**
     * Releases all resources for a task: shuffle producer registration, native executor, memory, and exchange
     * client.
     */
    void releaseAllResources(TaskInfo info, String taskId, Runnable afterRelease) {
        var candidate = new java.util.concurrent.CompletableFuture<Void>();
        var release = info.claimResourcesRelease(candidate);
        if (release != candidate) {
            release.join();
            return;
        }
        try {
            unregisterShuffleProducerIfNeeded(info);
            releaseExecutorIfNeeded(info);
            afterRelease.run();
            memoryReleaser.accept(info);
            release.complete(null);
        } catch (RuntimeException | Error failure) {
            release.completeExceptionally(failure);
            throw failure;
        }
    }

    /**
     * Unregisters this executor from the shared Flight server before releasing its native handle.
     * Called before executor release on both completion and failure paths to prevent resource leaks
     * from orphaned registrations.
     */
    void unregisterShuffleProducerIfNeeded(TaskInfo info) {
        if (info.isWorkerExecuted()) {
            return;
        }
        byte[] receipt = info.stagedExecutorReleaseReceipt();
        if (receipt != null) {
            // This is the actual joined Native return, staged before Java reconciliation.
            // Validate its full attempt and drain before avoiding commands to a retired owner.
            validateFinalReceipt(info, receipt);
            return;
        }
        if (shuffleProducers != null) {
            long handle = info.executorHandle();
            if (handle != 0) {
                shuffleProducers.unregisterProducer(handle);
            }
        }
    }

    /**
     * Releases the Native executor once, allowing concurrent callers to wait for the same join
     * outcome before releasing task memory.
     */
    void releaseExecutorIfNeeded(TaskInfo info) {
        var candidate = new java.util.concurrent.CompletableFuture<TaskReportEvidence>();
        var release = info.claimExecutorRelease(candidate);
        if (release != candidate) {
            release.join();
            return;
        }
        try {
            boolean workerExecuted = info.isWorkerExecuted();
            if (!workerExecuted && TaskNativeCreationRecovery.seal(info, deps == null ? null : deps.taskExecutor())) {
                release.complete(null);
                return;
            }
            long handle = info.executorHandle();
            if (handle == 0) {
                // The owner can already have joined on an earlier release whose Java-side
                // reconciliation failed. Always reconcile its exact retained return before
                // treating an absent handle as evidence that no executor was created.
                byte[] staged = info.stagedExecutorReleaseReceipt();
                if (staged != null) {
                    completeExecutorRelease(info, staged, release);
                    return;
                }
                if (!workerExecuted) {
                    throw new IllegalStateException("Actual Native owner has no release receipt");
                }
                release.complete(null);
                return;
            }
            byte[] receipt = releaseActualExecutor(info, handle);
            // The Native owner stops being tracked the instant the release returns, so retire the
            // cached handle before validating its receipt. A rejected receipt must not leave a
            // cancellation path pointing at a handle that JNI no longer tracks.
            if (!info.compareAndSetExecutorHandle(handle, 0)) {
                throw new IllegalStateException(
                        "Executor handle changed during release: task=" + info.taskId());
            }
            completeExecutorRelease(info, receipt, release);
            LOG.debug("event=executor_released taskId={} handle={}", info.taskId(), handle);
        } catch (RuntimeException | Error failure) {
            release.completeExceptionally(failure);
            LOG.error(
                    "event=executor_release_failed taskId={} handle={}",
                    info.taskId(),
                    info.executorHandle(),
                    failure);
            throw failure;
        }
    }

    private static void completeExecutorRelease(
            TaskInfo info, byte[] receipt,
            java.util.concurrent.CompletableFuture<TaskReportEvidence> release) {
        var evidence = validateFinalReceipt(info, receipt);
        var report = evidence.report();
        info.setReleasedTaskStats(
                report.hasNativeTaskStats() ? report.getNativeTaskStats() : null);
        release.complete(evidence);
        info.stageExecutorReleaseReceipt(null);
    }

    private byte[] releaseActualExecutor(TaskInfo info, long handle) {
        byte[] receipt = info.stagedExecutorReleaseReceipt();
        if (receipt != null) return receipt;
        if (deps == null || deps.taskExecutor() == null) {
            throw new IllegalStateException("Task executor is unavailable during release");
        }
        if (!info.isWorkerExecuted() && deps.exchangeTransport() != null) {
            deps.exchangeTransport().releaseInputs(handle);
        }
        // A successful COMPACT stage has a separate exact inventory report. Explicit
        // retirement may own release before the completion monitor captures that report.
        // Read the actual joined backend status while its original handle still exists;
        // a compact release receipt by itself cannot reconstruct a stage inventory.
        if (info.request() != null && TaskCompletionMonitor.isCompactionStage(info.request().taskRequest())
                && info.initialTerminalTaskEvidence() == null) {
            var observed = TaskCompletionMonitor.validateTerminalEvidence(
                    info.request().taskRequest(), deps.taskExecutor().getTaskStatus(handle));
            if (observed.report().hasCompactionStageReceipt()) {
                info.setTerminalTaskEvidence(observed);
            }
        }
        receipt = deps.taskExecutor().releaseTask(handle)
                .orElseThrow(() -> new IllegalStateException(
                        "Task release returned no final report: " + info.taskId()));
        info.stageExecutorReleaseReceipt(receipt);
        return receipt;
    }

    private static TaskReportEvidence validateFinalReceipt(TaskInfo info, byte[] receipt) {
        var evidence = TaskCompletionMonitor.validateTerminalEvidence(info.request().taskRequest(), receipt);
        var report = evidence.report();
        var expectedDrain = !info.isWorkerExecuted()
                ? org.pangrova.protocol.v2.ExecutionDrainState
                        .EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                : report.getState() == org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED
                        ? org.pangrova.protocol.v2.ExecutionDrainState
                                .EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED
                        : org.pangrova.protocol.v2.ExecutionDrainState
                                .EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER;
        if (report.getExecutionDrainState() != expectedDrain) {
            throw new IllegalStateException(
                    "Released task receipt has no actual executor drain evidence");
        }
        if (!info.isWorkerExecuted()
                && report.getState() == org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED
                && !report.hasNativeTaskStats()) {
            throw new IllegalStateException(
                    "Finished Native task release returned no final statistics: " + info.taskId());
        }
        if (report.hasNativeTaskStats()
                && !report.getNativeTaskStats().getUnknownFields().asMap().isEmpty()) {
            throw new IllegalStateException(
                    "Released Native task statistics contain unknown fields: " + info.taskId());
        }
        return evidence;
    }
}
