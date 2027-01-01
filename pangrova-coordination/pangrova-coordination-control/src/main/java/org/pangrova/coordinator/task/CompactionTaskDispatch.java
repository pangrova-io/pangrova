package org.pangrova.coordinator.task;

import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.query.api.journal.TaskStateEvent;

/** Borrowed tracking operations for the original durable COMPACT task handoff. */
public interface CompactionTaskDispatch {
    void prepareTaskDispatch(SubmitTaskRequest request, WorkerInfo worker);

    TaskStateEvent issuanceFact(SubmitTaskRequest request, WorkerInfo worker);

    void unregisterUndispatchedTask(String queryId, String taskId);

    boolean originalDispatchAcknowledged(String taskId);

    boolean beginOriginalDispatch(SubmitTaskRequest request, WorkerInfo worker);

    void finishOriginalDispatch(SubmitTaskRequest request, boolean acknowledged);

    /**
     * Resolves a dispatch this process did not acknowledge from the installed
     * durable owner. Empty means no durable original dispatch exists.
     */
    java.util.Optional<Boolean> resolveOriginalDispatch(SubmitTaskRequest request);

    /** Installs the sole durable original-dispatch resolver; replacement is rejected. */
    void installOriginalDispatchResolver(
            java.util.function.Function<SubmitTaskRequest, java.util.Optional<Boolean>> resolver);
}
