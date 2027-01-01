package org.pangrova.worker.execution;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Optional;

/**
 * Executes canonical tasks in the Worker JVM instead of the Native engine.
 *
 * <p>A backend owns its positive handle namespace and must return a canonical
 * terminal report from {@link #release}. It never reports Native statistics and
 * never publishes a target catalog; the Coordinator remains the publication owner.</p>
 */
@Experimental
public interface WorkerExecutedTaskBackend extends AutoCloseable {

    /** A managed CDC Worker receives the head proven during task admission, never a mutable catalog lookup. */
    interface ManagedCdc extends WorkerExecutedTaskBackend {
        long createManaged(TaskRequest request, org.pangrova.protocol.catalog.IcebergWriteTaskContract.Head head);
    }

    boolean supports(TaskKind taskKind);

    /** COMPACT requires positive qualification of the exact request, not a task-kind advertisement. */
    default boolean supportsRequest(TaskRequest request) {
        return request.getTaskKind() != TaskKind.TASK_KIND_COMPACT_STAGE && supports(request.getTaskKind());
    }

    /** Creates one backend-owned task; the returned handle must be positive. */
    long create(TaskRequest request);

    void start(long handle);

    boolean isFinished(long handle);

    /** Waits for the Worker task's terminal report to become available. */
    boolean awaitFinished(long handle, int waitMillis) throws InterruptedException;

    /** Returns the actual canonical terminal candidate; never a synthetic success. */
    byte[] getTaskStatus(long handle);

    /** Optional JVM telemetry; absent/failed statistics must not be fabricated. */
    default byte[] getTaskStats(long handle) {
        throw new UnsupportedOperationException("Worker-executed backend exposes no Native statistics");
    }

    void cancel(long handle);

    /** Returns every commit fragment staged by the completed task. */
    java.util.List<byte[]> getCommitFragments(long handle);

    /** Releases the backend handle and returns its exact terminal report when still owned. */
    Optional<byte[]> release(long handle);

    @Override
    void close();
}
