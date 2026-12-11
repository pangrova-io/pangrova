package org.pangrova.worker.catalog;

import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.worker.task.TaskManager;

import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Lends only the registered Worker's live identity and existing admission checks to Native read roles. */
final class NativeReadTaskChecks {
    private final Supplier<WorkerExecutionIdentity> identity;
    private final Consumer<Long> verifyEpoch;
    private final BiConsumer<String, ExecutionOwnerIdentity> verifyOwner;

    NativeReadTaskChecks(TaskManager tasks) {
        var current = Objects.requireNonNull(tasks);
        identity = current::workerExecutionIdentity;
        verifyEpoch = current::verifyControlEpochForAdmission;
        verifyOwner = current::verifyExecutionOwnerForControl;
    }

    WorkerExecutionIdentity workerExecutionIdentity() {
        return identity.get();
    }

    void verifyCurrentOwner(TaskAttemptId attempt) {
        verifyEpoch.accept(attempt.getControlEpoch());
        verifyOwner.accept(attempt.getQueryOrJobId(), attempt.getExecutionOwner());
    }
}
