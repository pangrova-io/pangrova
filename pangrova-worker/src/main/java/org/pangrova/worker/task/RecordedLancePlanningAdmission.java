package org.pangrova.worker.task;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.v2.ErrorClass;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionError;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;

import java.util.Objects;

/** The Worker owns the exact planning attempt until its actual Native resources join. */
@Internal
public final class RecordedLancePlanningAdmission {
    private final TaskManager tasks;
    private final TaskAdmissionSealRequest seal;
    private final TaskAdmissionRegistry.Reservation reservation;

    RecordedLancePlanningAdmission(TaskManager tasks, TaskAdmissionSealRequest seal,
            TaskAdmissionRegistry.Reservation reservation) {
        this.tasks = tasks;
        this.seal = seal;
        this.reservation = reservation;
    }

    /** The active Native handle receives seal cancellation, including cancellation before it was opened. */
    public void onCancel(Runnable cancelNative) {
        tasks.taskAdmissions.bindRecordedPlanningCancellation(seal, Objects.requireNonNull(cancelNative));
    }

    /** Enables a new Native action or return only while its original task is still live and unsealed. */
    public void requireOriginal() {
        tasks.currentAdmissionOwner().verifyCurrentOwner(seal.getAttempt());
        reservation.checkCanPublish();
    }

    /** Called only after Native, its plugin and source declaration have joined and released. */
    public void joined() {
        // This is exit-only evidence. The authenticated reply, not this exit receipt, owns the plan result.
        var result = TaskReport.newBuilder().setAttempt(seal.getAttempt()).setState(TaskState.TASK_STATE_CANCELLED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_RECONCILED)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .setError(ExecutionError.newBuilder().setErrorClass(ErrorClass.ERROR_CLASS_CANCELLED)
                        .setCode(LanceRecordedPlanningCommand.JOINED_CODE)
                        .setMessage("Recorded Lance planning no longer owns any Native resources")
                        .setFailedComponent("lance-planning")).build();
        tasks.taskAdmissions.recordedLancePlanningJoined(seal, result);
    }
}
