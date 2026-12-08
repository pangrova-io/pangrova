package org.pangrova.worker.task;

import org.pangrova.protocol.rest.task.TaskReportEvidence;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;

import org.pangrova.worker.task.report.TaskStatusReporter;

import org.pangrova.protocol.rest.data.WriteResultDescriptor;
import org.pangrova.common.client.error.ErrorDetail;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.worker.enums.TaskState;
import org.pangrova.worker.task.memory.TaskMemoryAllocator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;

/**
 * Collects task statistics and reports status to the coordinator.
 * Extracted from TaskManager to isolate status reporting concerns.
 */
final class TaskStatusCollector {

    private static final Logger LOG = LoggerFactory.getLogger(TaskStatusCollector.class);
    private static final ErrorDetail CONTROL_CANCELLATION =
            new ErrorDetail("TASK_CANCELLED", "Cancellation", "Task cancelled by control plane");

    private final TaskStatusReporter reporter;
    private final String workerId;
    private final TaskMemoryAllocator memoryAllocator;

    TaskStatusCollector(TaskStatusReporter reporter, String workerId,
                        TaskMemoryAllocator memoryAllocator) {
        this.reporter = reporter;
        this.workerId = workerId;
        this.memoryAllocator = memoryAllocator;
    }

    void reportStatus(TaskInfo info, String state, ErrorDetail error) {
        reportStatus(info, state, error, info.terminalTaskEvidence());
    }

    /** Reserves the canonical finish sequence before arming result release or awaiting its ACK. */
    void reportFinishedResult(TaskInfo info, Runnable watchResult, Runnable onAcknowledgement) {
        if (reporter == null) {
            watchResult.run();
            onAcknowledgement.run();
            return;
        }
        boolean released = info.resourcesReleased();
        info.publishResultStatus(released,
                () -> prepareTerminalReport(info, "FINISHED", null, info.terminalTaskEvidence(), released),
                report -> {
                    watchResult.run();
                    return reporter.reportTerminal(report);
                }, onAcknowledgement).whenComplete((ignored, failure) -> {
                    if (failure != null) {
                        LOG.error("event=result_finish_publication_pending taskId={}", info.taskId(), failure);
                    }
                });
    }

    void reportWorkerTerminalStatus(TaskInfo info, String state, ErrorDetail error) {
        if (reporter == null) {
            return;
        }
        if (!"FAILED".equals(state) && !"CANCELLED".equals(state)) {
            throw new IllegalArgumentException("Worker terminal status must be unsuccessful");
        }
        var taskState = "CANCELLED".equals(state)
                ? org.pangrova.protocol.v2.TaskState.TASK_STATE_CANCELLED
                : org.pangrova.protocol.v2.TaskState.TASK_STATE_FAILED;
        var canonical = org.pangrova.protocol.task.WorkerTerminalTaskReports.unsuccessful(
                info.request().taskRequest(), taskState, error, releasedReportMessage(info));
        reportReconciledStatus(info, state, error, canonical);
    }

    void reportWorkerTerminalFailure(TaskInfo info, org.pangrova.protocol.v2.ExecutionError error) {
        if (reporter == null) return;
        var canonical = org.pangrova.protocol.task.WorkerTerminalTaskReports.unsuccessfulWithError(
                info.request().taskRequest(), org.pangrova.protocol.v2.TaskState.TASK_STATE_FAILED,
                error, releasedReportMessage(info));
        reportReconciledStatus(info, "FAILED", new ErrorDetail(error.getCode(), error.getErrorClass().name(),
                error.getMessage()), canonical);
    }

    private void reportReconciledStatus(TaskInfo info, String state, ErrorDetail error,
            org.pangrova.protocol.v2.TaskReport canonical) {
        var initial = attachActualDrain(info, canonical);
        boolean released = info.resourcesReleased();
        if (TaskCompletionMonitor.isCompactionStage(info.request().taskRequest())) {
            if (!released) {
                throw new IllegalStateException("Compaction failure precedes actual resource release");
            }
            var drain = CanonicalExecutionDrainReports.decode(
                    CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(initial).toByteArray(),
                    info.request().taskRequest().getAttempt());
            info.publishTerminalStatus(true,
                    () -> buildReport(info, state, terminalError(drain), TaskReportEvidence.encode(drain)),
                    reporter::report);
            return;
        }
        info.publishTerminalStatus(released,
                () -> {
                    if (released && "CANCELLED".equals(state)) {
                        return releasedReport(info, state, error, initial);
                    }
                    var report = released ? attachActualDrain(info, initial) : initial;
                    return buildReport(info, state, error, TaskReportEvidence.encode(report));
                }, reporter::report);
    }

    private static org.pangrova.protocol.v2.TaskReport releasedReportMessage(TaskInfo info) {
        var actual = info.executorReleaseReceipt();
        return actual == null ? null : actual.report();
    }

    private static TaskReportEvidence withActualDrain(TaskInfo info, org.pangrova.protocol.v2.TaskReport canonical) {
        return TaskReportEvidence.encode(attachActualDrain(info, canonical));
    }

    private static org.pangrova.protocol.v2.TaskReport attachActualDrain(
            TaskInfo info, org.pangrova.protocol.v2.TaskReport canonical) {
        var report = canonical.toBuilder().setExecutionDrainState(info.executionDrainState());
        if (info.executorHandle() == 0 && info.executorReleaseReceipt() == null) {
            report.getUsageBuilder().setObjectStoreReadBytes(info.preNativeReadBytes());
        }
        return report.build();
    }

    /** Reads only the exact successful resource-release checkpoint, never a poll/ACK or handle value. */
    java.util.Optional<org.pangrova.protocol.v2.TaskReport> executionDrainReceipt(TaskInfo info) {
        if (!info.resourcesReleased()) return java.util.Optional.empty();
        var actual = info.executorReleaseReceipt();
        if (actual != null) return java.util.Optional.of(actual.report());
        if (info.executionDrainState() != org.pangrova.protocol.v2.ExecutionDrainState
                .EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER) {
            throw new IllegalStateException("Resource release lacks verified closed admission");
        }
        var closed = org.pangrova.protocol.task.CanonicalTaskAdmissionSeals.closedWithoutOwner(
                org.pangrova.protocol.task.CanonicalTaskAdmissionSeals.create(info.request().taskRequest()));
        return java.util.Optional.of(closed.toBuilder().setUsage(closed.getUsage().toBuilder()
                .setObjectStoreReadBytes(info.preNativeReadBytes())).build());
    }

    /** The seal response and terminal publication must agree on the outcome of a cancelled attempt. */
    java.util.Optional<org.pangrova.protocol.v2.TaskReport> controlDrainReceipt(TaskInfo info) {
        var state = info.getState();
        return switch (state) {
            case FINISHED, FAILED -> executionDrainReceipt(info);
            case CANCELLED -> executionDrainReceipt(info).map(actual -> cancelledDrainEvidence(info, actual).report());
            default -> java.util.Optional.empty();
        };
    }

    private void reportStatus(
            TaskInfo info, String state, ErrorDetail error, TaskReportEvidence terminalReport) {
        if (reporter == null) {
            return;
        }
        if ("FINISHED".equals(state) && info.request() != null
                && TaskCompletionMonitor.isCompactionStage(info.request().taskRequest())) {
            publishCompactionSuccess(info, false);
            return;
        }
        if ("FINISHED".equals(state) || "FAILED".equals(state) || "CANCELLED".equals(state)) {
            boolean released = info.resourcesReleased();
            info.publishTerminalStatus(released,
                    () -> prepareTerminalReport(info, state, error, terminalReport, released), reporter::report);
        } else {
            reporter.reportProgress(buildReport(info, state, error, terminalReport));
        }
    }

    /** Stage output has its own ACK before the independent actual physical exit can be published. */
    private void publishCompactionSuccess(TaskInfo info, boolean requireReleased) {
        var stage = requireCompactionStage(info);
        boolean released = info.resourcesReleased();
        if (requireReleased && !released) {
            throw new IllegalStateException("Compaction retirement precedes actual resource release");
        }
        var drain = released ? requireCompactionDrain(info) : null;
        info.publishTerminalStatus(false, () -> buildReport(info, "FINISHED", null, stage), reporter::report);
        if (released) {
            info.publishTerminalStatus(true, () -> buildReport(info, "FINISHED", null, drain), reporter::report);
        }
    }

    private static TaskReportEvidence requireCompactionStage(TaskInfo info) {
        var stage = info.initialTerminalTaskEvidence();
        if (stage == null) {
            throw new IllegalStateException("Compaction success lacks original stage evidence");
        }
        CompactionStageCodec.requireStageReport(info.request().taskRequest(), stage.report());
        return stage;
    }

    private static boolean finishedCompaction(TaskInfo info) {
        return info.getState() == TaskState.FINISHED && info.request() != null
                && TaskCompletionMonitor.isCompactionStage(info.request().taskRequest());
    }

    private static TaskReportEvidence requireCompactionDrain(TaskInfo info) {
        var actual = info.executorReleaseReceipt();
        if (actual == null || !info.resourcesReleased()) {
            throw new IllegalStateException("Compaction publication lacks actual executor drain evidence");
        }
        var drain = CanonicalExecutionDrainReports.decode(
                CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(actual.report()).toByteArray(),
                info.request().taskRequest().getAttempt());
        if (drain.getState() != org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED) {
            throw new IllegalStateException("Successful compaction stage conflicts with actual drain state");
        }
        return TaskReportEvidence.encode(drain);
    }

    private TaskStatusReport prepareTerminalReport(
            TaskInfo info, String state, ErrorDetail error, TaskReportEvidence terminalReport, boolean released) {
        if (!released) return buildReport(info, state, error, terminalReport);
        if (terminalReport != null && !"CANCELLED".equals(state)) {
            if (terminalReport == info.executorReleaseReceipt()
                    && terminalReport.report().getState() == TaskStateMapper.toProtoState(TaskState.valueOf(state))) {
                return buildReport(info, state, error, terminalReport);
            }
            return buildReport(info, state, error, withActualDrain(info, terminalReport.report()));
        }
        return releasedReport(info, state, error, terminalReport == null ? null : terminalReport.report());
    }

    /** Publishes the actual later release, without cancelling a successfully consumed result. */
    void reportReleasedTerminal(TaskInfo info) {
        if (reporter == null) return;
        if (finishedCompaction(info)) {
            // Explicit successful retirement uses the same stage-then-drain owner as
            // ordinary completion, even when it reaches publication first.
            publishCompactionSuccess(info, true);
            return;
        }
        info.publishTerminalStatus(true, () -> releasedReport(info), reporter::report);
    }

    java.util.concurrent.CompletionStage<Void> reportReleasedTerminalAsync(TaskInfo info) {
        if (reporter == null) return java.util.concurrent.CompletableFuture.completedFuture(null);
        if (finishedCompaction(info)) {
            var stage = requireCompactionStage(info);
            var drain = requireCompactionDrain(info);
            return info.publishResultStatus(false, () -> buildReport(info, "FINISHED", null, stage),
                    reporter::reportTerminal, null).thenCompose(ignored ->
                            info.publishResultStatus(true, () -> buildReport(info, "FINISHED", null, drain),
                                    reporter::reportTerminal, null));
        }
        return info.publishResultStatus(true, () -> releasedReport(info), reporter::reportTerminal, null);
    }

    void retryInitialResultStatus(TaskInfo info) {
        if (reporter != null) info.retryInitialResultStatus(reporter::reportTerminal);
    }

    private TaskStatusReport releasedReport(TaskInfo info) {
        return releasedReport(info, info.getState().name(), null, null);
    }

    private TaskStatusReport releasedReport(TaskInfo info, String state, ErrorDetail error,
            org.pangrova.protocol.v2.TaskReport terminalReport) {
        var actual = executionDrainReceipt(info).orElseThrow(() ->
                new IllegalStateException("Terminal publication lacks actual released execution evidence"));
        if ("CANCELLED".equals(state)) {
            var evidence = cancelledDrainEvidence(info, actual);
            return buildReport(info, state, terminalError(evidence.report()), evidence);
        }
        if (terminalReport != null) {
            // A classified Worker failure can differ from the Native execution outcome.
            return buildReport(info, state, error, withActualDrain(info, terminalReport));
        }
        if ("FINISHED".equals(state)) {
            if (actual.getState() != org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED) {
                throw new IllegalStateException("Successful Worker state conflicts with actual release state");
            }
            return buildReport(info, state, null, retainedEvidence(info, actual));
        } else if ("FAILED".equals(state)) {
            if (!actual.hasError()) {
                throw new IllegalStateException("Failed terminal publication lacks its original classified failure");
            }
            ErrorDetail failure = terminalError(actual);
            var canonical = org.pangrova.protocol.task.WorkerTerminalTaskReports.unsuccessful(
                    info.request().taskRequest(), TaskStateMapper.toProtoState(TaskState.valueOf(state)),
                    failure, actual);
            return buildReport(info, state, failure, withActualDrain(info, canonical));
        } else {
            throw new IllegalStateException("Released task is not terminal: " + state);
        }
    }

    private static TaskReportEvidence cancelledDrainEvidence(
            TaskInfo info, org.pangrova.protocol.v2.TaskReport actual) {
        var cancelled = org.pangrova.protocol.v2.TaskState.TASK_STATE_CANCELLED;
        if (actual.getState() == cancelled) {
            return retainedEvidence(info, actual);
        }
        // Native may finish staging just before the Worker commits cancellation.
        // Both channels report that logical outcome with the verified release checkpoint.
        var reconciled = org.pangrova.protocol.task.WorkerTerminalTaskReports.unsuccessful(
                info.request().taskRequest(), cancelled, CONTROL_CANCELLATION, actual);
        return withActualDrain(info, reconciled);
    }

    private static TaskReportEvidence retainedEvidence(TaskInfo info, org.pangrova.protocol.v2.TaskReport report) {
        var actual = info.executorReleaseReceipt();
        return actual != null ? actual : TaskReportEvidence.encode(report);
    }

    private static ErrorDetail terminalError(org.pangrova.protocol.v2.TaskReport report) {
        if (!report.hasError()) return null;
        var error = report.getError();
        return new ErrorDetail(error.getCode(), error.getErrorClass().name(), error.getMessage());
    }

    private TaskStatusReport buildReport(TaskInfo info, String state, ErrorDetail error, TaskReportEvidence terminal) {
        long seq = info.nextReportSequence();
        var canonical = terminal == null ? null : terminal.report();
        // The compaction envelopes carry only the typed stage inventory or independent exit.
        // They cannot acquire synthetic Native statistics or ordinary write fragments.
        boolean compact = info.request() != null
                && TaskCompletionMonitor.isCompactionStage(info.request().taskRequest());
        var taskStats = compact ? null : collectTaskStats(info, state, canonical);
        WriteResultDescriptor writeResult = compact ? null : collectWriteResult(info, state);
        SubmitTaskRequest req = info.request();
        if (req == null || !req.taskRequest().hasAttempt()) {
            throw new IllegalStateException(
                    "Cannot report task status without fenced request identity: task="
                            + info.taskId());
        }
        // Use coordinator's taskId from the request for status reporting.
        // The coordinator registers tasks by this ID in CoordinatorTaskTracker.
        // Using the worker's internal taskId would cause a mismatch and the
        // coordinator's awaitTaskCompletion future would never complete.
        TaskStatusReport report = TaskStatusReport.fromEvidence(req.taskRequest().getAttempt(),
                info.taskType(), workerId, state, taskStats, error, writeResult,
                seq, System.currentTimeMillis(), terminal);
        logStatusReport(info, state, seq);
        return report;
    }

    void logTaskSubmitted(String taskId) {
        LOG.info("event=task_submitted taskId={} workerId={}", taskId, workerId);
    }

    void logTaskCompleted(String taskId) {
        LOG.info("event=task_completed taskId={} workerId={}", taskId, workerId);
    }

    void logTaskError(String taskId, Exception cause) {
        LOG.error("event=task_failed taskId={} workerId={} error={}",
                taskId, workerId, cause.getMessage(), cause);
    }

    private NativeTaskStats collectTaskStats(
            TaskInfo info, String state, org.pangrova.protocol.v2.TaskReport canonical) {
        if (canonical != null && canonical.hasNativeTaskStats()) {
            var stats = canonical.getNativeTaskStats();
            logCacheUsage(info.taskId(), stats.getCacheHitCount(), stats.getCacheMissCount(),
                    stats.getCacheEvictionCount(), stats.getCacheAdmissionRejectionCount());
            return null;
        }
        var captured = info.terminalTaskStats();
        if (captured != null && captured.getSerializedSize() > 0) {
            logCacheUsage(info.taskId(), captured.getCacheHitCount(), captured.getCacheMissCount(),
                    captured.getCacheEvictionCount(), captured.getCacheAdmissionRejectionCount());
            return captured.getBuildKeySummariesCount() == 0
                    ? captured : captured.toBuilder().clearBuildKeySummaries().build();
        }
        if ("FINISHED".equals(state) && info.request() != null
                && TaskCompletionMonitor.isWorkerExecuted(info.request().taskRequest())) {
            return collectInProgressTaskStats(info);
        }
        if (isReleasedTerminalWithoutStats(info, state)) {
            if (!"FINISHED".equals(state)) {
                LOG.info("event=unsuccessful_terminal_native_stats_unavailable taskId={}", info.taskId());
                return null;
            }
            throw new IllegalStateException(
                    "Terminal task has no captured canonical NativeTaskStats: "
                            + info.taskId());
        }
        return collectInProgressTaskStats(info);
    }

    private static boolean isReleasedTerminalWithoutStats(TaskInfo info, String state) {
        return info.resourcesReleased()
                && ("FINISHED".equals(state) || "FAILED".equals(state) || "CANCELLED".equals(state));
    }

    private static void logCacheUsage(String taskId, long hits, long misses, long evictions, long rejected) {
        LOG.info("event=native_task_stats taskId={} cache_hit_count={} "
                        + "cache_miss_count={} cache_eviction_count={} "
                        + "cache_admission_rejection_count={}",
                taskId, hits, misses, evictions, rejected);
    }

    private NativeTaskStats collectInProgressTaskStats(TaskInfo info) {
        long elapsed = java.time.Duration.between(info.startTime(), Instant.now()).toMillis();
        long outputRows = info.outputBatches();
        long outputBytes = info.outputBytes();
        long memoryBytes = (memoryAllocator != null)
                ? memoryAllocator.resolveCurrentMemoryUsage(info.memoryAccount()) : 0;
        long peakMemory = (memoryAllocator != null) ? memoryAllocator.resolvePeakMemoryUsage(info.memoryAccount()) : 0;
        if (memoryAllocator != null) {
            memoryAllocator.logMemoryWarningIfNeeded(info.memoryAccount(), memoryBytes);
        }
        return NativeTaskStats.newBuilder()
                .setRowsRead(outputRows).setRowsWritten(outputRows)
                .setBytesRead(outputBytes).setBytesWritten(outputBytes)
                .setElapsedTimeMs(elapsed).setMemoryBytes(memoryBytes).setPeakMemoryBytes(peakMemory)
                .build();
    }

    private WriteResultDescriptor collectWriteResult(TaskInfo info, String state) {
        if (!info.isWriteTask() && !info.isWorkerExecuted()) {
            return null;
        }
        long totalRows = info.outputBatches();
        long totalBytes = info.outputBytes();
        // Only the successful logical terminal outcome may publish a commit fragment. The
        // joined resource-release owner has already retained its exact original bytes in TaskInfo.
        boolean finished = "FINISHED".equals(state);
        byte[] metadata = finished ? info.commitMetadata() : null;
        return new WriteResultDescriptor(List.of(), totalRows, totalBytes,
                metadata != null ? metadata : new byte[0],
                info.isWorkerExecuted() ? info.terminalCommitFragments() : List.of());
    }

    private void logStatusReport(TaskInfo info, String state, long seq) {
        LOG.debug("event=status_report taskId={} stage={} partition={} type={} state={} seq={}",
                info.taskId(), info.stageId(), info.partitionId(), info.taskType(), state, seq);
    }
}
