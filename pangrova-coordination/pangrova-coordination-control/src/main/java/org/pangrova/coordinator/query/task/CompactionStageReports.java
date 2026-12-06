package org.pangrova.coordinator.query.task;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.query.statement.WorkerCompactionStageDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.task.CanonicalExecutionDrainReports;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;

import java.util.Objects;
import java.util.Optional;

/**
 * Internal stage callback, installed only after qualified Worker admission/report delivery.
 * Uses the original task tracker and durable journal; never invokes query or table publication.
 */
@Internal
public final class CompactionStageReports {
    private final CoordinatorTaskTracker tracker;
    private final WorkerCompactionStageDispatcher dispatcher;

    /** Uses the shared tracker and exact original stage dispatcher. */
    public CompactionStageReports(CoordinatorTaskTracker tracker, WorkerCompactionStageDispatcher dispatcher) {
        this.tracker = Objects.requireNonNull(tracker);
        this.dispatcher = Objects.requireNonNull(dispatcher);
    }

    /** Accepts one previously validated and sequence-owned ordinary report. */
    public boolean accept(SubmitTaskRequest expected, TaskStatusReport report, Optional<TaskReport> canonical) {
        var request = expected.taskRequest();
        String taskId = request.getAttempt().getTaskId();
        String queryId = request.getAttempt().getQueryOrJobId();
        if (request.getTaskKind() != TaskKind.TASK_KIND_COMPACT_STAGE
                || !expected.equals(tracker.getTaskRequest(taskId))) {
            return false;
        }
        if (!TaskStatusReceiver.isTerminalTaskState(report.state())) {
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
        try (var publication = tracker.enterReportPublication(expected, report, false)) {
            if (!publication.publicationCompleted()) {
                if (stage) {
                    dispatcher.retainStageReport(request, report.workerId(), report.reportSequence(),
                            report.timestampMs(), report.canonicalTaskReport());
                    // Durable output is not task exit; keep the ordinary execution owner.
                } else {
                    tracker.recordExecutionDrain(expected, status);
                    if (!tracker.updateTaskState(queryId, taskId, report.state())) return false;
                }
                publication.accepted();
            }
        }
        return true;
    }
}
