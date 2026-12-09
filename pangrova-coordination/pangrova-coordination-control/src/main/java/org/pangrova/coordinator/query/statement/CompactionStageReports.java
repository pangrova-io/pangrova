package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.task.CompactionTaskReports;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.coordinator.query.task.CompactionStageReportSink;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Internal stage callback, installed only after qualified Worker admission/report delivery.
 * Uses the original task tracker and durable journal; never invokes query or table publication.
 */
@Internal
public final class CompactionStageReports implements CompactionStageReportSink {
    private final CompactionTaskReports tracker;
    private final WorkerCompactionStageDispatcher dispatcher;
    private final Consumer<String> progress;

    /** Uses the shared tracker and exact original stage dispatcher. */
    public CompactionStageReports(CompactionTaskReports tracker, WorkerCompactionStageDispatcher dispatcher,
            Consumer<String> progress) {
        this.tracker = Objects.requireNonNull(tracker);
        this.dispatcher = Objects.requireNonNull(dispatcher);
        this.progress = Objects.requireNonNull(progress);
    }

    /** Accepts one previously validated and sequence-owned ordinary report. */
    @Override
    public boolean accept(SubmitTaskRequest expected, TaskStatusReport report, Optional<TaskReport> canonical) {
        var request = expected.taskRequest();
        String taskId = request.getAttempt().getTaskId();
        String queryId = request.getAttempt().getQueryOrJobId();
        if (request.getTaskKind() != TaskKind.TASK_KIND_COMPACT_STAGE
                || !expected.equals(tracker.getTaskRequest(taskId))) {
            return false;
        }
        if (!isTerminalTaskState(report.state())) {
            return tracker.updateTaskState(queryId, taskId, report.state());
        }
        if (canonical.isEmpty() || !canonical.get().equals(report.canonicalStatus())) return false;
        var status = canonical.orElseThrow();
        boolean stage = status.hasCompactionStageReceipt();
        if (stage) {
            CompactionStageCodec.requireStageReport(request, status);
        } else if (status.getExecutionDrainState() != ExecutionDrainState.EXECUTION_DRAIN_STATE_UNSPECIFIED) {
            CanonicalExecutionDrainReports.decode(report.canonicalTaskReport(), request.getAttempt());
        } else {
            return false;
        }
        boolean retire = false;
        boolean advanced = false;
        try (var publication = tracker.enterReportPublication(expected, report, false)) {
            if (!publication.publicationCompleted()) {
                if (stage) {
                    dispatcher.retainStageReport(request, report.workerId(), report.reportSequence(),
                            report.timestampMs(), report.canonicalTaskReport());
                    // Durable output is not task exit; keep the ordinary execution owner.
                } else {
                    tracker.recordExecutionDrain(expected, status);
                    // Do not depend on optional tracker observers for the original COMPACT
                    // authority: the exact physical exit must survive the ACK and a restart.
                    dispatcher.retainDrainReport(request, report.workerId(), report.canonicalTaskReport());
                    if (!tracker.updateTaskState(queryId, taskId, report.state())) return false;
                }
                // Check settlement while the report still owns its publication lease.
                retire = !stage && dispatcher.hasCompletedStage(request);
                publication.accepted();
                advanced = true;
            } else if (!stage) {
                retire = dispatcher.hasCompletedStage(request);
            }
        }
        if (!stage) {
            // Report publication and its required observers have actually exited.
            // Keep the bounded ACK tombstone but release the full request on a settled stage.
            tracker.signalTaskTerminal(queryId, taskId);
            if (retire) tracker.unregisterRecordedDrainedTask(taskId);
        }
        // Only after durable publication and its actual callback lease have exited.
        // The host may wake early, but must re-read the exact page authority.
        if (advanced) progress.accept(queryId);
        return true;
    }

    private static boolean isTerminalTaskState(String state) {
        return "FINISHED".equals(state) || "FAILED".equals(state) || "CANCELLED".equals(state);
    }
}
