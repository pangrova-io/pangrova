package org.pangrova.coordinator.scheduler;

import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.v2.RuntimeFilterBinding;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.query.api.journal.TaskStateEvent;

/**
 * Dispatches a task to a target worker.
 *
 * <p>Implementation: {@link RemoteTaskDispatcher} — sends a real HTTP POST
 * to the Worker's {@code /v1/task} endpoint via JDK HttpClient.</p>
 */
public interface TaskDispatcher {

    /**
     * Obtains a positive live exact compaction qualification before durable admission.
     * A transport without this route cannot schedule an original compaction stage.
     */
    default boolean qualifyCompactionStage(SubmitTaskRequest request, WorkerInfo worker) {
        return false;
    }

    /** Binds the selected physical Worker before task intent or frozen COPY authority is persisted. */
    default SubmitTaskRequest bindWorkerIdentity(SubmitTaskRequest request, WorkerInfo worker) {
        var expected = worker.workerExecutionIdentity().toProto();
        var attempt = request.taskRequest().getAttempt();
        if (attempt.hasWorkerExecutionIdentity()) {
            if (!attempt.getWorkerExecutionIdentity().equals(expected)) {
                throw new IllegalStateException("Task target differs from the registered Worker incarnation");
            }
            return request;
        }
        return request.withBoundTask(request.taskRequest().toBuilder()
                .setAttempt(attempt.toBuilder().setWorkerExecutionIdentity(expected)).build());
    }

    /**
     * Binds coordinator-owned control identity before a request is registered
     * and sent. Implementations that do not add transport identity return the
     * immutable request unchanged.
     */
    default SubmitTaskRequest bindControlIdentity(SubmitTaskRequest request) {
        return request;
    }

    /** Binds private frozen inputs after control/access/output binding, before admission seals are registered. */
    default SubmitTaskRequest bindSourceInput(SubmitTaskRequest request) {
        return request;
    }

    DispatchResult dispatch(SubmitTaskRequest request, WorkerInfo worker);

    /** Sends an already bound request without replacing its persisted attempt. */
    default DispatchResult dispatchBound(SubmitTaskRequest request, WorkerInfo worker) {
        return dispatch(request, worker);
    }

    /**
     * Asynchronously dispatches a task to a target worker.
     * Default implementation wraps the synchronous dispatch in a CompletableFuture.
     */
    default CompletableFuture<DispatchResult> dispatchAsync(SubmitTaskRequest request, WorkerInfo worker) {
        return CompletableFuture.supplyAsync(() -> dispatch(request, worker));
    }

    /** Sends an already bound request without replacing its persisted attempt. */
    default CompletableFuture<DispatchResult> dispatchBoundAsync(SubmitTaskRequest request, WorkerInfo worker) {
        return dispatchAsync(request, worker);
    }

    /** Returns true only when the exact Worker attempt acknowledged the runtime filter. */
    default CompletableFuture<Boolean> injectDynamicFilter(TaskAttemptId attempt,
            RuntimeFilterBinding update, WorkerInfo worker) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Runtime filter delivery is unavailable"));
    }

    /** Resolves only the exact currently registered original Worker, never an alternate placement. */
    default java.util.Optional<WorkerInfo> originalWorker(TaskStateEvent issued) {
        return java.util.Optional.empty();
    }

    /** Recovers exit-only evidence for an original durable issuance, not a new task. */
    default CompletableFuture<SchedulerCancelResult> recoverTaskDrain(TaskStateEvent issued) {
        return CompletableFuture.completedFuture(
                SchedulerCancelResult.failed("Original task recovery is unavailable", false));
    }

    /**
     * Cancels a running task on the specified worker.
     * Default implementation returns a FAILED result.
     *
     * @param request    the exact issued task to cancel
     * @param workerHost the host of the worker running the task
     * @param httpPort   the HTTP port of the worker
     * @return structured cancel result with status, error detail, and retryability
     */
    default SchedulerCancelResult cancelTask(SubmitTaskRequest request, String workerHost, int httpPort) {
        return SchedulerCancelResult.failed("Cancel not supported by this dispatcher", false);
    }

    /**
     * Requests the same exact admission seal with a caller-owned transport deadline.
     * The default must not promise a bound that its transport cannot enforce.
     */
    default SchedulerCancelResult cancelTask(SubmitTaskRequest request, String workerHost, int httpPort,
            Duration timeout) {
        return SchedulerCancelResult.failed("Bounded cancellation not supported by this dispatcher", false);
    }
}
