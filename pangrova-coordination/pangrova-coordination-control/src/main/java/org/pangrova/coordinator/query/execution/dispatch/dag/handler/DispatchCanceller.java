package org.pangrova.coordinator.query.execution.dispatch.dag.handler;

import org.pangrova.execution.task.StageDispatchRecord;

import java.util.List;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.task.TaskCancelRetrier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles cancellation of dispatched tasks and task registration bookkeeping.
 * Extracted from DAGDispatchEngine to isolate cancel/registration concerns.
 *
 * <p>BUG-D12 fix: delegates individual cancel calls to {@link TaskCancelRetrier}
 * which logs at WARN on failure and enqueues for periodic retry, instead of
 * silently swallowing failures at DEBUG level.</p>
 */
public final class DispatchCanceller {

    private static final Logger LOG = LoggerFactory.getLogger(DispatchCanceller.class);

    private final CoordinatorTaskTracker taskTracker;
    private final TaskCancelRetrier.CancelTask cancelTask;

    public DispatchCanceller(TaskDispatcher dispatcher,
                      CoordinatorTaskTracker taskTracker) {
        this(taskTracker, new TaskCancelRetrier(dispatcher, taskTracker)::cancelWithRetry);
    }

    public DispatchCanceller(CoordinatorTaskTracker taskTracker, TaskCancelRetrier.CancelTask cancelTask) {
        this.taskTracker = taskTracker;
        this.cancelTask = cancelTask;
    }

    /**
     * Cancels all dispatched tasks for a failed query.
     * BUG-D12 fix: delegates to {@link TaskCancelRetrier#cancelWithRetry}
     * so failures are logged at WARN and enqueued for retry.
     */
    public void cancelAllTasks(String queryId,
                        List<StageDispatchRecord> dispatched) {
        LOG.warn("event=cancel_all_tasks queryId={} taskCount={}", queryId, dispatched.size());
        Throwable firstFailure = null;
        for (StageDispatchRecord rec : dispatched) {
            try {
                cancelTask.cancelWithRetry(queryId, rec.result().taskId(),
                        rec.result().workerHost(), rec.workerHttpPort());
            } catch (RuntimeException | LinkageError failure) {
                // This is an attempt to cancel; neither success nor a transport failure proves exit.
                // Keep each original peer eligible for cancellation even after a prior peer failed.
                if (firstFailure == null) {
                    firstFailure = failure;
                } else if (firstFailure != failure) {
                    firstFailure.addSuppressed(failure);
                }
            }
        }
        if (firstFailure instanceof RuntimeException runtime) throw runtime;
        if (firstFailure instanceof LinkageError linkage) throw linkage;
    }

    /** Cancels through the retained exact request, not a raw task-id network command. */
    public void cancelTask(String queryId, String taskId, String workerHost, int workerHttpPort) {
        cancelTask.cancelWithRetry(queryId, taskId, workerHost, workerHttpPort);
    }

    /**
     * Registers a dispatched task in the task tracker with scheduling state and deadline.
     */
    public void registerDispatchedTask(String queryId, DispatchResult result, String workerId) {
        String taskId = result.taskId();
        // The state machine was installed before HTTP dispatch. A Worker may
        // already have reported RUNNING or a terminal state by this point.
        taskTracker.getTaskState(queryId, taskId);
        taskTracker.assignWorker(taskId, workerId);
    }

    /** Registers the immutable task identity before any bytes are sent to a Worker. */
    public void prepareTaskDispatch(
            org.pangrova.protocol.rest.task.SubmitTaskRequest request,
            org.pangrova.coordinator.worker.WorkerInfo worker) {
        taskTracker.prepareTaskDispatch(request, worker);
    }

    public void enterTaskDispatch(org.pangrova.protocol.rest.task.SubmitTaskRequest request) {
        taskTracker.enterTaskDispatch(request);
    }

    /** Captures the original prepared event and the exact Worker address and binary seal. */
    public org.pangrova.query.api.journal.TaskStateEvent issuanceFact(
            org.pangrova.protocol.rest.task.SubmitTaskRequest request,
            org.pangrova.coordinator.worker.WorkerInfo worker) {
        return taskTracker.issuanceFact(request, worker);
    }

    /** Records the actual bound SDK write allocation in the ordinary task journal. */
    public org.pangrova.query.api.journal.TaskStateEvent issuanceFact(
            org.pangrova.protocol.rest.task.SubmitTaskRequest request,
            org.pangrova.coordinator.worker.WorkerInfo worker,
            org.pangrova.protocol.catalog.OriginalSdkWriteAdmission original) {
        return taskTracker.issuanceFact(request, worker, original);
    }

    /** Rolls back a prepared task only when dispatch did not start. */
    public void discardPreparedTask(
            org.pangrova.protocol.rest.task.SubmitTaskRequest request) {
        var attempt = request.taskRequest().getAttempt();
        taskTracker.unregisterUndispatchedTask(
                attempt.getQueryOrJobId(), attempt.getTaskId());
    }

    /**
     * Converts a dispatch failure into a query exception while retaining the original cause.
     */
    public static RuntimeException wrapIfNeeded(Throwable failure, String queryId) {
        if (failure instanceof RuntimeException runtime) {
            return runtime;
        }
        if (failure instanceof LinkageError linkage) {
            return new PangrovaException(PangrovaErrorCode.COORDINATOR_DISPATCH_FAILED,
                    "DAG dispatch could not link a runtime class [queryId=" + queryId + "]: " + linkage, linkage);
        }
        if (!(failure instanceof Exception)) {
            return new RuntimeException(failure);
        }
        return new PangrovaException(PangrovaErrorCode.RUNTIME_TASK_FAILED,
                "Query execution failed [queryId=" + queryId + "]", failure);
    }
}
