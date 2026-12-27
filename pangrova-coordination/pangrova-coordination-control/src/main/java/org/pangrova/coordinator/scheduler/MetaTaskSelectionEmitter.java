package org.pangrova.coordinator.scheduler;

import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;

/**
 * Emits the exact original Meta task-selection evidence required by a Worker's
 * authenticated execution-authority read before any network dispatch. The
 * request is already fully bound (Worker incarnation, execution owner, control
 * epoch and source inputs); implementations must not rewrite or relax it.
 */
@FunctionalInterface
public interface MetaTaskSelectionEmitter {
    /** Return only the detached approval for a table-free read, empty for registered writes. */
    com.google.protobuf.ByteString emit(SubmitTaskRequest exactRequest, WorkerInfo worker);
}
