package org.pangrova.worker.task;

import org.pangrova.worker.task.state.TaskStateTransitions;

import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;

import java.util.Optional;

/** Exact admission sealing and real drain-receipt retention for one task manager. */
@org.pangrova.common.concurrency.ThreadSafe
final class TaskAdmissionControl {
    private final TaskManager owner;

    TaskAdmissionControl(TaskManager owner) { this.owner = owner; }

    Optional<TaskReport> seal(TaskAdmissionSealRequest request) {
        CanonicalTaskAdmissionSeals.validate(request, request.getAttempt().getTaskId());
        var attempt = request.getAttempt();
        if (owner.retiredWorkerExecutionIdentity(attempt)) {
            owner.verifyExistingCleanupControlEpoch(attempt.getControlEpoch());
            return Optional.of(CanonicalTaskAdmissionSeals.retiredIncarnation(request));
        }
        owner.verifyWorkerExecutionIdentity(attempt);
        boolean known = owner.taskAdmissions.knownIdentity(request);
        boolean existingCleanup = known || owner.taskAdmissions.deadlineExpired(request.getDeadlineEpochMs());
        String id = attempt.getTaskId();
        boolean maintenance = owner.metaTaskAdmissionConfigured()
                && (id.startsWith("compact-") || id.startsWith("lance-recorded-planning-")
                        || id.startsWith("lance-finalization-"));
        if (maintenance && known && owner.taskAdmissions.sealedWithoutOwner(request)) {
            return Optional.of(CanonicalTaskAdmissionSeals.closedWithoutOwner(request));
        }
        if (maintenance && !known) {
            // The original dispatch can outlive the owner. A successor may close only that
            // dispatch. Never install its old execution owner or arm the local epoch.
            owner.requireCompactionSeal(request);
        } else if (existingCleanup) {
            owner.verifyExistingCleanupControlEpoch(attempt.getControlEpoch());
        } else {
            owner.verifyControlEpochForAdmission(attempt.getControlEpoch());
            owner.verifyExecutionOwnerForControl(attempt.getQueryOrJobId(), attempt.getExecutionOwner());
        }
        var sealed = owner.taskAdmissions.seal(request, existingCleanup);
        var receipt = sealed.exitReceipt(request);
        if (receipt.isPresent()) return receipt;
        if (owner.taskAdmissions.cancelLanceMaintenance(request)) {
            return owner.taskAdmissions.seal(request, true).exitReceipt(request);
        }
        var source = owner.sourcePreparations();
        if (source != null && source.owns(request)) return source.seal(request);
        TaskInfo info = owner.tasks.get(sealed.workerTaskId());
        if (info == null) return Optional.empty();
        if (TaskStateTransitions.isTerminal(info.getState())) {
            if (info.releasingResources()) return captureReceipt(info);
            owner.releaseTaskExecutor(info.taskId());
        } else {
            owner.cancelForAdmissionSeal(info.taskId());
        }
        return captureReceipt(info);
    }

    void completed(TaskInfo info) {
        if (info.request() == null) return;
        captureReceipt(info);
        owner.taskAdmissions.removeExpired(info.request().taskRequest().getAttempt().getTaskId(), info.taskId());
    }

    private Optional<TaskReport> captureReceipt(TaskInfo info) {
        if (owner.statusCollector == null) return Optional.empty();
        var receipt = owner.statusCollector.controlDrainReceipt(info);
        if (receipt.isEmpty()) return Optional.empty();
        TaskReport compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(receipt.orElseThrow());
        owner.taskAdmissions.retainDrainReceipt(info.taskId(), compact,
                info.request().taskRequest().getDeadlineEpochMs());
        return Optional.of(compact);
    }
}
