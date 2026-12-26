package org.pangrova.protocol.execution.identity;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.TaskAttemptId;

/** Shared identity requirements before task admission, delivery or an attempt digest. */
@Internal
public final class TaskAttemptIdentity {
    private TaskAttemptIdentity() {}

    /** Validates the original task attempt identity before use. */
    public static void requireValid(TaskAttemptId attempt) {
        if (attempt.getQueryOrJobId().isBlank()
                || attempt.getTaskId().isBlank()
                || attempt.getPlanEpoch() <= 0
                || attempt.getFencingToken() <= 0
                || attempt.getControlEpoch() <= 0
                || attempt.getStageId() < 0 || attempt.getPartitionId() < 0 || attempt.getAttemptId() < 0
                || !attempt.getUnknownFields().asMap().isEmpty()) {
            throw incompleteAttempt();
        }
        validateExecutionOwner(attempt);
        if (attempt.hasWorkerExecutionIdentity()) {
            WorkerExecutionIdentity.from(attempt.getWorkerExecutionIdentity());
        }
    }

    private static void validateExecutionOwner(TaskAttemptId attempt) {
        if (!attempt.hasExecutionOwner()
                || attempt.getExecutionOwner().getOwnerId().isBlank()
                || attempt.getExecutionOwner().getOwnerIncarnation().isBlank()
                || attempt.getExecutionOwner().getFencingToken() <= 0
                || !attempt.getExecutionOwner().getUnknownFields().asMap().isEmpty()) {
            throw incompleteAttempt();
        }
    }

    private static IllegalArgumentException incompleteAttempt() {
        return new IllegalArgumentException(
                "TaskRequest attempt and execution-owner identity are incomplete");
    }
}
