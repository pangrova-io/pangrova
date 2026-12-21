package org.pangrova.coordinator.query.execution;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.coordinator.task.CoordinatorTaskTracker.RealtimeInitialWriteDrain;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.query.lifecycle.QueryStateMachine;

/** Moves only the original CREATE control continuation off its task-report thread. */
final class RealtimeInitialWriteCompletion {
    private RealtimeInitialWriteCompletion() {}

    interface Deadline {
        void arm(CompletableFuture<?> completion, long delayMs, Supplier<? extends RuntimeException> failure);
    }

    static CompletionStage<DispatchResult> await(QueryStateMachine parent, DispatchResult result,
            RealtimeInitialWriteDrain drain, Deadline deadline, LongSupplier clock,
            Runnable requireOriginalOwner, Executor executor) {
        var completion = drain.completion();
        var terminal = parent.terminalStateReady();
        terminal.thenAccept(state -> completion.completeExceptionally(
                new CancellationException("Original realtime CREATE terminated before its initial Worker drain")));
        completion.whenComplete((ignored, failure) -> {
            if (failure != null) drain.abandon(failure);
            terminal.cancel(false);
        });
        try {
            long remaining = drain.deadlineEpochMs() - clock.getAsLong();
            if (remaining <= 0) completion.completeExceptionally(expired());
            else deadline.arm(completion, remaining, RealtimeInitialWriteCompletion::expired);
        } catch (RuntimeException failure) {
            completion.completeExceptionally(failure);
        }
        return completion.handleAsync((ignored, failure) -> {
            if (failure != null) throw new CompletionException(failure);
            if (clock.getAsLong() >= drain.deadlineEpochMs()) throw expired();
            if (parent.isTerminal()) throw new CancellationException("Original realtime CREATE terminated");
            requireOriginalOwner.run();
            return result;
        }, executor);
    }

    private static PangrovaException expired() {
        return new PangrovaException(PangrovaErrorCode.RUNTIME_TASK_FAILED,
                "Original realtime initial Worker drain exceeded its admitted deadline");
    }
}
