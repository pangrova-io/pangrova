package org.pangrova.coordinator.task;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.query.api.lifecycle.QueryOperation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Tracks exact task cancellations across query cleanup, DAG failures and speculative attempts.
 * The coordinator periodically retries retained targets until the Worker seal or an independently
 * validated execution-drain receipt confirms the actual exit.
 */
public final class TaskCancelRetrier {

    /** Submit an exact cancellation without exposing the shared retry queue. */
    @FunctionalInterface
    public interface CancelTask {
        void cancelWithRetry(String queryId, String taskId, String workerHost, int httpPort);
    }

    private static final Logger LOG = LoggerFactory.getLogger(TaskCancelRetrier.class);

    private final TaskDispatcher dispatcher;
    private final CoordinatorTaskTracker taskTracker;

    /**
     * Tracks exact generic cancellation retries and queued closed Dataset result releases.
     * Key: taskId, Value: cancel target metadata.
     */
    private final ConcurrentHashMap<String, PendingCancel> pendingCancels = new ConcurrentHashMap<>();
    // A protected Dataset read owns at most one original direct output task.
    // Only these queued releases need a keyed retirement lookup.
    private final ConcurrentHashMap<String, PendingCancel> directReleasesByQuery = new ConcurrentHashMap<>();

    private record PendingCancel(CancelTarget target, DirectReadRelease directRead) {}

    /** Identity marker: an older removal cannot clear a later entry with the same target fields. */
    private static final class DirectReadRelease {
        private final String taskId;

        private DirectReadRelease(String taskId) { this.taskId = taskId; }
    }

    /**
     * Immutable snapshot of the information needed to retry a cancel RPC.
     */
    public record CancelTarget(String queryId, String workerHost, int httpPort) {}

    public TaskCancelRetrier(TaskDispatcher dispatcher,
                             CoordinatorTaskTracker taskTracker) {
        this.dispatcher = checkNotNull(dispatcher, "dispatcher must not be null");
        this.taskTracker = checkNotNull(taskTracker, "taskTracker must not be null");
        taskTracker.addQueryRetirementListener(this::forgetRetiredDirectReads);
    }

    private void forgetRetiredDirectReads(String queryId) {
        // Tracker retirement already proved every original task's physical drain and delivered observers.
        // This only drops the now-redundant in-memory direct-result request; it does not report drain.
        var retired = directReleasesByQuery.remove(queryId);
        if (retired != null) pendingCancels.remove(retired.directRead().taskId, retired);
    }

    /**
     * Attempts to cancel a task on its assigned worker. On failure, logs at
     * WARN and keeps the exact target for periodic retry via {@link #retryPendingCancels()}.
     *
     * @param queryId    the owning query identifier
     * @param taskId     the task to cancel
     * @param workerHost the worker host running the task
     * @param httpPort   the worker HTTP port
     */
    public void cancelWithRetry(String queryId, String taskId,
                                String workerHost, int httpPort) {
        var pending = new PendingCancel(new CancelTarget(queryId, workerHost, httpPort), null);
        forgetDirectReadIndex(pendingCancels.put(taskId, pending));
        retrySingleCancel(taskId, pending);
    }

    /** Queues only a previously acknowledged direct Dataset result whose original close is published. */
    public void requestDirectReadRelease(SubmitTaskRequest issued, WorkerInfo worker) {
        if (!taskTracker.retainsDirectReadResult(issued, worker)) return;
        var attempt = issued.taskRequest().getAttempt();
        var queryId = attempt.getQueryOrJobId();
        QueryOperation operation;
        try {
            operation = taskTracker.enterQueryMetadataOperation(queryId);
        } catch (IllegalStateException closed) {
            if (taskTracker.retainsDirectReadResult(issued, worker)) throw closed;
            return;
        }
        // No RPC here. This operation prevents retirement (and its queue cleanup) from
        // completing between the exact result recheck and putting the pending entry.
        try (operation) {
            if (taskTracker.retainsDirectReadResult(issued, worker)) {
                var target = new CancelTarget(queryId, worker.host(), worker.httpPort());
                enqueueDirectRead(target, attempt.getTaskId());
            }
        }
    }

    private void enqueueDirectRead(CancelTarget target, String taskId) {
        var pending = new PendingCancel(target, new DirectReadRelease(taskId));
        // Publish the index before the retry loop can observe the entry. Any pre-existing generic
        // cancellation remains the owner of the task queue, and must not acquire a direct marker.
        if (directReleasesByQuery.putIfAbsent(target.queryId(), pending) == null
                && pendingCancels.putIfAbsent(taskId, pending) != null) {
            forgetDirectReadIndex(pending);
        }
    }

    /**
     * Retries cancellation for all CANCEL_PENDING tasks. Intended to be
     * called from the existing periodic {@code checkTaskTimeouts} scheduler.
     *
     * <p>Successfully cancelled tasks are removed from the pending set.
     * Tasks that still fail remain pending for the next retry cycle.</p>
     *
     * @return the number of tasks successfully cancelled in this cycle
     */
    public int retryPendingCancels() {
        if (pendingCancels.isEmpty()) {
            return 0;
        }
        int cancelled = 0;
        for (Map.Entry<String, PendingCancel> entry : pendingCancels.entrySet()) {
            if (retrySingleCancel(entry.getKey(), entry.getValue())) {
                cancelled++;
            }
        }
        if (!pendingCancels.isEmpty()) {
            LOG.warn("event=cancel_pending_remaining count={}", pendingCancels.size());
        }
        return cancelled;
    }

    private boolean retrySingleCancel(String taskId, PendingCancel pending) {
        var target = pending.target();
        try {
            if (directReadRequestRemoved(taskId, pending)) return false;
            var retained = taskTracker.executionDrainReceipt(taskId);
            if (retained.filter(report -> report.getAttempt().getQueryOrJobId().equals(target.queryId())).isPresent()) {
                // Physical receipt is not observer completion. A rejected
                // durable consumer must be retried from the same receipt,
                // without sending another cancellation to the Worker.
                return taskTracker.retryRetainedExecutionDrain(taskId, target.queryId())
                        && removePending(taskId, pending);
            }
            var request = taskTracker.getTaskRequest(taskId);
            if (directReadRequestRemoved(taskId, pending)) return false;
            if (request == null) throw new IllegalStateException("Cannot seal an unissued exact task: " + taskId);
            if (!request.taskRequest().getAttempt().getQueryOrJobId().equals(target.queryId())) {
                throw new IllegalStateException("Cancellation belongs to another query");
            }
            SchedulerCancelResult result = dispatcher.cancelTask(request, target.workerHost(), target.httpPort());
            if (result.isSuccess()) {
                taskTracker.recordExecutionDrain(request, result.executionDrainReceipt());
                if (!taskTracker.retryRetainedExecutionDrain(taskId, target.queryId())) return false;
                removePending(taskId, pending);
                LOG.info("event=cancel_retry_success queryId={} taskId={}", target.queryId(), taskId);
                return true;
            }
            LOG.warn("event=cancel_retry_failed queryId={} taskId={} status={} error={}",
                    target.queryId(), taskId, result.status(), result.errorMessage());
        } catch (Exception e) {
            LOG.warn("event=cancel_retry_exception queryId={} taskId={} error={}",
                    target.queryId(), taskId, e.getMessage());
        }
        return false;
    }

    private boolean directReadRequestRemoved(String taskId, PendingCancel pending) {
        return pending.directRead() != null && pendingCancels.get(taskId) != pending;
    }

    private boolean removePending(String taskId, PendingCancel pending) {
        if (!pendingCancels.remove(taskId, pending)) return false;
        forgetDirectReadIndex(pending);
        return true;
    }

    private void forgetDirectReadIndex(PendingCancel pending) {
        if (pending != null && pending.directRead() != null) {
            directReleasesByQuery.remove(pending.target().queryId(), pending);
        }
    }

    /**
     * Returns the number of tasks currently awaiting cancel retry.
     * Exposed for testing and monitoring.
     */
    public int pendingCount() {
        return pendingCancels.size();
    }

    /**
     * Returns an unmodifiable snapshot of pending task IDs.
     * Exposed for testing.
     */
    public Set<String> pendingTaskIds() {
        return Set.copyOf(pendingCancels.keySet());
    }
}
