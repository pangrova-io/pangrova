package org.pangrova.worker.task;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.worker.copy.WorkerRetainedStageFileReader;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;

/** Original Worker-JVM FILE task; admission is sealed during cancellation, not considered physically drained. */
@Internal
public final class RetainedStageFileTaskAdmission implements WorkerRetainedStageFileReader.LocalTask {
    private final TaskManager tasks;
    private final TaskAdmissionSealRequest seal;
    private final TaskAdmissionRegistry.Reservation reservation;

    RetainedStageFileTaskAdmission(TaskManager tasks, TaskAdmissionSealRequest seal,
            TaskAdmissionRegistry.Reservation reservation) {
        this.tasks = tasks;
        this.seal = seal;
        this.reservation = reservation;
    }

    /** Fences every new provider operation against cancellation, expiry and the original execution owner. */
    @Override public void requireCurrent() {
        tasks.currentAdmissionOwner().verifyCurrentOwner(seal.getAttempt());
        reservation.checkCanPublish();
    }

    /** Success receipt; invoke only after the exact read, its response and the local claim all physically joined. */
    @Override public void joined() {
        var result = TaskReport.newBuilder().setAttempt(seal.getAttempt()).setState(TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED).build();
        tasks.taskAdmissions.retainedStageFileReadJoined(seal, result);
    }

    /** Only the original JVM reader can prove its failed read and both close operations have joined. */
    @Override public void failedAndJoined() {
        tasks.taskAdmissions.retainedStageFileReadJoined(seal, CanonicalTaskAdmissionSeals.closedWithoutOwner(seal));
    }
}
