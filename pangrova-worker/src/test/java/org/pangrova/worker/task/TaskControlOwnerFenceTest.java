package org.pangrova.worker.task;

import org.pangrova.worker.exception.ExecutionOwnerFenceException;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskRequest;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TaskControlOwnerFenceTest {
    @Test
    void controlAndTaskAdmissionShareOneExactOwnerFence() {
        try (var manager = TaskManager.forHttpWiringOnly()) {
            var first = identity("owner-a", 10);
            var second = identity("owner-b", 11);
            var readOwner = manager.currentAdmissionOwner();
            manager.requireControlEpochHandshake();
            manager.observeControlEpoch(17);
            var read = task(first).taskRequest().getAttempt().toBuilder().setControlEpoch(17).build();
            assertThatThrownBy(() -> readOwner.verifyCurrentOwner(read)).isInstanceOf(ExecutionOwnerFenceException.class);
            manager.verifyExecutionOwnerForAdmission(task(first));
            var next = read.toBuilder().setExecutionOwner(second).build();
            assertThatThrownBy(() -> readOwner.verifyCurrentOwner(next)).isInstanceOf(ExecutionOwnerFenceException.class);
            readOwner.verifyCurrentOwner(read);
            assertThatThrownBy(() -> manager.verifyExecutionOwnerForControl("execution-1", identity("owner-b", 10)))
                    .isInstanceOf(ExecutionOwnerFenceException.class);
            manager.verifyExecutionOwnerForControl("execution-1", second);
            assertThatThrownBy(() -> manager.verifyExecutionOwnerForAdmission(task(first)))
                    .isInstanceOf(ExecutionOwnerFenceException.class);
            assertThatThrownBy(() -> readOwner.verifyCurrentOwner(read)).isInstanceOf(ExecutionOwnerFenceException.class);
            assertThatCode(() -> manager.verifyExecutionOwnerForAdmission(task(second))).doesNotThrowAnyException();
            var updated = read.toBuilder().setExecutionOwner(second).build();
            readOwner.verifyCurrentOwner(updated);
            manager.observeControlEpoch(18);
            assertThatThrownBy(() -> readOwner.verifyCurrentOwner(updated))
                    .isInstanceOf(org.pangrova.worker.exception.ControlEpochFenceException.class);
        }
    }

    private static ExecutionOwnerIdentity identity(String owner, long token) {
        return ExecutionOwnerIdentity.newBuilder().setOwnerId(owner).setOwnerIncarnation(owner + "-incarnation")
                .setFencingToken(token).build();
    }

    private static SubmitTaskRequest task(ExecutionOwnerIdentity owner) {
        return SubmitTaskRequest.from(TaskRequest.newBuilder().setAttempt(TaskAttemptId.newBuilder()
                .setQueryOrJobId("execution-1").setTaskId("task-1").setExecutionOwner(owner)).build());
    }
}
