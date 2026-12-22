package org.pangrova.worker.task.admission;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;

/** Task-owned admission boundary for recorded Lance maintenance work; grants no execution authority. */
@Internal
public interface LanceMaintenanceTaskPort {
    WorkerAdmissionFences.CurrentOwner currentOwner();

    void verifyAdmissionDeadline(long deadlineEpochMs);

    Admission admitRecordedLancePlanning(TaskAdmissionSealRequest authority);

    Admission admitRecordedLanceFinalization(TaskAdmissionSealRequest authority);

    /** One original recorded Lance admission; Native resources must join and release before joined(). */
    interface Admission {
        void onCancel(Runnable cancelNative);

        void requireOriginal();

        void joined();
    }
}
