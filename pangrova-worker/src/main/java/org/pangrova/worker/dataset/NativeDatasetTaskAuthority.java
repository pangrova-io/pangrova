package org.pangrova.worker.dataset;

import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.worker.task.TaskManager;

import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Live canonical Worker and admission checks borrowed from the original task owner. */
final class NativeDatasetTaskAuthority {
    private final Supplier<WorkerExecutionIdentity> workerIdentity;
    private final Consumer<Long> controlEpoch;
    private final BiConsumer<String, ExecutionOwnerIdentity> executionOwner;

    NativeDatasetTaskAuthority(TaskManager tasks) {
        var owner = Objects.requireNonNull(tasks);
        workerIdentity = owner::workerExecutionIdentity;
        controlEpoch = owner::verifyControlEpochForAdmission;
        executionOwner = owner::verifyExecutionOwnerForControl;
    }

    WorkerExecutionIdentity workerExecutionIdentity() {
        return workerIdentity.get();
    }

    void verifyControlEpochForAdmission(Long epoch) {
        controlEpoch.accept(epoch);
    }

    void verifyExecutionOwnerForControl(String execution, ExecutionOwnerIdentity owner) {
        executionOwner.accept(execution, owner);
    }
}
