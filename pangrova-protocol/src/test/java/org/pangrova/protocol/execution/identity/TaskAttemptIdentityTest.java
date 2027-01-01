package org.pangrova.protocol.execution.identity;

import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;

import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class TaskAttemptIdentityTest {
    private static final UnknownFieldSet EXTRA = UnknownFieldSet.newBuilder().mergeVarintField(901, 1).build();

    @Test
    void allowsPrePlacementAndChecksBothPartsOfTheAssignedWorker() {
        var original = attempt();
        TaskAttemptIdentity.requireValid(original);
        var target = new WorkerExecutionIdentity("00000000-0000-0000-0000-000000000001",
                "00000000-0000-0000-0000-000000000002").toProto();
        var bound = original.toBuilder().setWorkerExecutionIdentity(target).build();
        TaskAttemptIdentity.requireValid(bound);
        reject(bound.toBuilder().setWorkerExecutionIdentity(target.toBuilder().clearIncarnationId()));
        reject(bound.toBuilder().setWorkerExecutionIdentity(target.toBuilder().clearAdmissionDomainId()));
        reject(bound.toBuilder().setWorkerExecutionIdentity(target.toBuilder().setUnknownFields(EXTRA)));
    }

    @Test
    void rejectsIncompleteAttemptsOwnersAndUnrecognizedExtensions() {
        var original = attempt();
        reject(original.toBuilder().setAttemptId(-1));
        reject(original.toBuilder().clearControlEpoch());
        reject(original.toBuilder().clearFencingToken());
        reject(original.toBuilder().setUnknownFields(EXTRA));
        reject(original.toBuilder().clearExecutionOwner());
        var owner = original.getExecutionOwner();
        reject(original.toBuilder().setExecutionOwner(owner.toBuilder().clearFencingToken()));
        reject(original.toBuilder().setExecutionOwner(owner.toBuilder().clearOwnerIncarnation()));
        reject(original.toBuilder().setExecutionOwner(owner.toBuilder().setUnknownFields(EXTRA)));
    }

    private static TaskAttemptId attempt() {
        return CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_READ, new byte[] {1})
                .getAttempt().toBuilder().clearWorkerExecutionIdentity().build();
    }

    private static void reject(TaskAttemptId.Builder attempt) {
        var invalid = attempt.build();
        assertThatIllegalArgumentException().isThrownBy(() -> TaskAttemptIdentity.requireValid(invalid));
    }
}
