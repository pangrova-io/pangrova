package org.pangrova.worker.task.admission;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.task.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.util.Objects;
import java.util.function.BooleanSupplier;
import org.pangrova.worker.enums.ControlEpochFenceReason;
import org.pangrova.worker.exception.ControlEpochFenceException;

/** Process-owned admission state shared by task submission, control operations and qualified Native reads. */
@Internal
public final class WorkerAdmissionFences {
    private final ProcessIncarnationStore process;
    private final ControlEpochFence control = new ControlEpochFence();
    private final ExecutionOwnerFence executions = new ExecutionOwnerFence();
    private final CurrentOwner current = new CurrentOwner();
    private final BooleanSupplier acceptingAdmissions;

    public WorkerAdmissionFences(ProcessIncarnationStore process, BooleanSupplier acceptingAdmissions) {
        this.process = Objects.requireNonNull(process);
        this.acceptingAdmissions = Objects.requireNonNull(acceptingAdmissions);
        process.claimAuthority("worker-task-admission");
    }

    public void requireHandshake() { control.requireHandshake(); }
    public void observeEpoch(long epoch) { control.observeAcknowledged(epoch); }
    public void verifyEpoch(Long epoch) {
        requireMembershipAdmission();
        control.verify(epoch);
        requireMembershipAdmission();
    }

    private void requireMembershipAdmission() {
        if (!acceptingAdmissions.getAsBoolean()) {
            throw new ControlEpochFenceException(ControlEpochFenceReason.CONTROL_PLANE_NOT_READY,
                    "Worker membership is not available for new admission");
        }
    }
    public void verifyExistingCleanup(long epoch) { control.verifyExistingCleanup(epoch); }

    /** Exact sealing may record historical absence at the current epoch, never admit work. */
    public void verifyCurrentCleanupEpoch(long epoch) { control.verify(epoch); }
    public void retireExecution(String executionId) { executions.retire(executionId); }

    public void verifyExecution(String executionId, org.pangrova.protocol.v2.ExecutionOwnerIdentity identity) {
        executions.verify(executionId, ExecutionOwnerIdentity.from(identity));
    }

    public CurrentOwner currentOwner() { return current; }

    /** Positive original Coordinator handshake; a local process ID alone is not registration. */
    public boolean hasObservedControlEpoch() { return control.currentEpoch().isPresent(); }

    /** Borrowed check against the live admission state. Only the task manager can advance or retire it. */
    public final class CurrentOwner {
        private CurrentOwner() {}

        public WorkerExecutionIdentity workerExecutionIdentity() {
            var identity = process.identity();
            return new WorkerExecutionIdentity(identity.ownershipDomainId(), identity.incarnationId());
        }

        public void verifyCurrentOwner(TaskAttemptId attempt) {
            verifyEpoch(attempt.getControlEpoch());
            executions.requireCurrent(attempt.getQueryOrJobId(),
                    ExecutionOwnerIdentity.from(attempt.getExecutionOwner()));
        }
    }
}
