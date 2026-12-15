package org.pangrova.worker.task;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.worker.enums.TaskAdmissionOwnerKind;
import org.pangrova.worker.task.admission.LanceMaintenanceTaskPort;
import org.pangrova.protocol.v2.ErrorClass;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionError;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;

import java.util.Objects;

/** Owns one original private Lance maintenance attempt until actual Native release. */
@Internal
public final class LanceMaintenanceAdmission implements LanceMaintenanceTaskPort.Admission {
    private final TaskManager tasks;
    private final TaskAdmissionSealRequest seal;
    private final TaskAdmissionRegistry.Reservation reservation;
    private final TaskAdmissionOwnerKind kind;

    LanceMaintenanceAdmission(TaskManager tasks, TaskAdmissionSealRequest seal,
            TaskAdmissionRegistry.Reservation reservation, TaskAdmissionOwnerKind kind) {
        this.tasks = tasks;
        this.seal = seal;
        this.reservation = reservation;
        this.kind = kind;
    }

    /** The active Native handle receives seal cancellation, including cancellation before it was opened. */
    @Override
    public void onCancel(Runnable cancelNative) {
        tasks.taskAdmissions.bindLanceMaintenanceCancellation(seal, kind, Objects.requireNonNull(cancelNative));
    }

    /** Enables a new Native action or return only while its original task is still live and unsealed. */
    @Override
    public void requireOriginal() {
        tasks.currentAdmissionOwner().verifyCurrentOwner(seal.getAttempt());
        reservation.checkCanPublish();
    }

    /** Called only after Native, its plugin and source declaration have joined and released. */
    @Override
    public void joined() {
        // This is exit-only evidence. The authenticated reply, not this exit receipt, owns the plan result.
        boolean planning = kind == TaskAdmissionOwnerKind.RECORDED_LANCE_PLANNING;
        var result = TaskReport.newBuilder().setAttempt(seal.getAttempt()).setState(TaskState.TASK_STATE_CANCELLED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_RECONCILED)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .setError(ExecutionError.newBuilder().setErrorClass(ErrorClass.ERROR_CLASS_CANCELLED)
                        .setCode(planning ? LanceRecordedPlanningCommand.JOINED_CODE
                                : LanceCompactionFinalCommand.JOINED_CODE)
                        .setMessage(planning ? "Recorded Lance planning no longer owns any Native resources"
                                : "Original Lance finalization no longer owns any Native resources")
                        .setFailedComponent(planning ? "lance-planning" : "lance-finalization")).build();
        tasks.taskAdmissions.lanceMaintenanceJoined(seal, kind, result);
    }
}
