package org.pangrova.coordinator.query.scheduling;

import java.util.function.Function;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.catalog.NativeWriteBinder;
import org.pangrova.scheduler.api.placement.PlacementWorker;
import org.pangrova.scheduler.speculation.SpeculativeAttemptDispatcher;

/** Adapts the coordinator Worker RPC dispatcher to the speculation transport port. */
public final class CoordinatorSpeculativeAttemptDispatcher implements SpeculativeAttemptDispatcher {

    private final TaskDispatcher dispatcher;
    private final Function<String, NativeWriteCommitTracker.WriteCommitState> findWrite;

    public CoordinatorSpeculativeAttemptDispatcher(TaskDispatcher dispatcher) {
        this(dispatcher, null);
    }

    public CoordinatorSpeculativeAttemptDispatcher(TaskDispatcher dispatcher, NativeWriteCommitTracker writes) {
        this.dispatcher = dispatcher;
        this.findWrite = writes == null ? queryId -> null : writes::peekWriteState;
    }

    @Override
    public TaskRequest allocationTemplateForReplacement(TaskRequest issued) {
        var options = issued.getExecutionOptions();
        var output = options.getWrite().getOutputBinding();
        if (!output.hasPhysical()) {
            return issued;
        }
        var state = findWrite.apply(issued.getAttempt().getQueryOrJobId());
        if (state == null
                || !issued.getSecurity().getTenantId().equals(state.session().getProperties().get("tenant_id"))
                || !issued.getSecurity().getPrincipal().equals(state.session().getUser())) {
            throw new IllegalStateException("Physical write replacement requires the admitted query write context");
        }
        WriteOutputBinding allocation;
        try {
            allocation = WriteOutputBinding.parseFrom(state.writeOutputBinding());
        } catch (InvalidProtocolBufferException failure) {
            throw new IllegalStateException("Invalid admitted write allocation", failure);
        }
        if (!allocation.hasPhysical() || !allocation.toBuilder().setPhysical(
                NativeWriteBinder.bindPhysical(allocation.getPhysical(), issued.getAttempt())).build().equals(output)) {
            throw new IllegalStateException("Issued physical write differs from its admitted allocation");
        }
        return issued.toBuilder().setExecutionOptions(options.toBuilder()
                .setWrite(options.getWrite().toBuilder().setOutputBinding(allocation))).build();
    }

    @Override
    public SubmitTaskRequest bindWorkerIdentity(SubmitTaskRequest request, PlacementWorker worker) {
        return dispatcher.bindWorkerIdentity(request, requireWorkerInfo(worker));
    }

    @Override
    public SubmitTaskRequest bindControlIdentity(SubmitTaskRequest request) {
        return dispatcher.bindControlIdentity(request);
    }

    @Override
    public SubmitTaskRequest bindSourceInput(SubmitTaskRequest request) {
        return dispatcher.bindSourceInput(request);
    }

    @Override
    public String dispatch(SubmitTaskRequest request, PlacementWorker worker) {
        return dispatcher.dispatchBound(request, requireWorkerInfo(worker)).taskId();
    }

    private static WorkerInfo requireWorkerInfo(PlacementWorker worker) {
        if (worker instanceof WorkerInfo info) {
            return info;
        }
        throw new IllegalArgumentException(
                "Coordinator Worker RPC requires a WorkerInfo dispatch target");
    }
}
