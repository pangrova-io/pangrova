package org.pangrova.coordinator.query.execution.dispatch.dag.runtime;

import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableStageRuntime;
import org.pangrova.shuffle.api.coordinator.RecoverableShuffleControl;
import org.pangrova.shuffle.api.coordinator.ShuffleLifecycleEvidence;
import org.pangrova.shuffle.api.ShuffleExecutionOwner;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.lifecycle.ResourceCloser;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** Owns volatile durable control passes in the shared DAG, retaining external allocations on failed passes. */
@Internal
public final class DurableDAGControl {
    private final DAGLifecycleController lifecycle;
    private final RecoverableShuffleControl shuffle;
    private final ConcurrentHashMap<String, DAGExecutionState> executions = new ConcurrentHashMap<>();

    /** Requires the same lifecycle and real external shuffle manager as ordinary stage dispatch. */
    public DurableDAGControl(DAGLifecycleController lifecycle, RecoverableShuffleControl shuffle) {
        this.lifecycle = java.util.Objects.requireNonNull(lifecycle, "lifecycle");
        this.shuffle = shuffle;
    }

    /** Whether this DAG has the existing externally governed Shuffle lifecycle. */
    public boolean supportsRecovery() { return shuffle != null; }

    /** Installs the original observation before scheduling, without replacing or cleaning external state. */
    public void observeOriginal(DAGExecutionState state, ShuffleLifecycleEvidence observer) {
        if (shuffle == null) {
            throw new IllegalStateException("Original query evidence requires governed Shuffle");
        }
        if (state.completion().isDone()) return;
        shuffle.bindDurableEvidence(state.queryId(), observer);
        state.completion().whenComplete((result, failure) -> shuffle.releaseEvidence(state.queryId(), observer));
    }

    /** Registers control, then invokes the sole engine's ordinary listener and root-stage scheduling. */
    public CompletableFuture<DispatchResult> start(DurableStageRuntime runtime, Consumer<DAGExecutionState> schedule) {
        if (shuffle == null) {
            throw new IllegalStateException("Durable DAG requires the actual governed external shuffle lifecycle");
        }
        var state = DAGExecutionState.create(runtime.control(), runtime.dag(), null, null, runtime, ignored -> { });
        if (executions.putIfAbsent(state.queryId(), state) != null) {
            throw new IllegalStateException("Exact durable execution is already active in the shared DAG engine");
        }
        // Expose completion only after this exact control pass has detached.
        // The durable dispatcher may settle the job and its anchor afterwards.
        var bound = new AtomicBoolean();
        var settled = state.completion().whenComplete((result, failure) ->
                settle(state, runtime, failure, bound.get()));
        try {
            // Cancellation and installation must not detach a pass that has not bound its own evidence.
            synchronized (state) {
                if (state.completion().isDone()) return settled;
                shuffle.bindDurableEvidence(state.queryId(), runtime.shuffleEvidence());
                bound.set(true);
                lifecycle.registerQuery(state.queryId(), state.dag(), runtime.queryContext());
            }
            if (!state.cancelled().get()) schedule.accept(state);
        } catch (RuntimeException | LinkageError failure) {
            completeFailure(state.completion(), failure, () ->
                    lifecycle.failDispatch(state.queryId(), state.dag(), state.cancelled(), state.dispatched()));
        }
        return settled;
    }

    private void settle(DAGExecutionState state, DurableStageRuntime runtime, Throwable failure, boolean bound) {
        try {
            if (failure != null && bound) {
                var owner = runtime.control().authority().executionAnchor();
                shuffle.detachDurableControl(state.queryId(), new ShuffleExecutionOwner(
                        owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken()));
            }
        } finally {
            executions.remove(state.queryId(), state);
        }
    }

    /** Cancels actual tasks and this pass, without deleting replay evidence or external producer data. */
    public void cancel(String executionId) {
        var state = executions.get(executionId);
        if (state != null) {
            synchronized (state) {
                if (state.completion().isDone()) return;
                completeFailure(state.completion(), new CancellationException(
                        "Durable execution control stopped; persisted allocations remain available for recovery"),
                        () -> lifecycle.failDispatch(executionId, state.dag(), state.cancelled(), state.dispatched()));
            }
        }
    }

    static void completeFailure(CompletableFuture<DispatchResult> completion, Throwable failure, Runnable cleanup) {
        try {
            ResourceCloser.closeAll(failure, cleanup);
        } finally {
            completion.completeExceptionally(failure);
        }
    }
}
