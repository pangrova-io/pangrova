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
    private final java.util.function.LongConsumer observeEpoch;
    private final BiConsumer<String, ExecutionOwnerIdentity> executionOwner;

    NativeDatasetTaskAuthority(TaskManager tasks) {
        var owner = Objects.requireNonNull(tasks);
        workerIdentity = owner::workerExecutionIdentity;
        controlEpoch = owner::verifyControlEpochForAdmission;
        observeEpoch = owner::observeControlEpoch;
        executionOwner = owner::verifyExecutionOwnerForControl;
    }

    WorkerExecutionIdentity workerExecutionIdentity() {
        return workerIdentity.get();
    }

    /** A separately enrolled observer can receive a verified Meta command before its first ordinary task. */
    void confirmScalarCommand(NativeScalarIndexControl.OriginalProof authority,
            org.pangrova.protocol.v2.RuntimeCommand command, long deadline, long epoch) {
        if (epoch <= 0 || System.currentTimeMillis() >= deadline) {
            throw new org.pangrova.worker.exception.ControlDeadlineExceededException();
        }
        authority.requireOriginal(command, deadline);
        if (System.currentTimeMillis() >= deadline) {
            throw new org.pangrova.worker.exception.ControlDeadlineExceededException();
        }
        observeEpoch.accept(epoch);
        verifyControlEpochForAdmission(epoch);
    }

    void verifyControlEpochForAdmission(Long epoch) {
        controlEpoch.accept(epoch);
    }

    void verifyExecutionOwnerForControl(String execution, ExecutionOwnerIdentity owner) {
        executionOwner.accept(execution, owner);
    }
}
