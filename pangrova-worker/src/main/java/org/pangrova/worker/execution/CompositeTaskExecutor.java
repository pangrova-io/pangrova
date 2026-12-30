package org.pangrova.worker.execution;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.protocol.rest.task.ValidatedTaskSubmission;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Routes canonical tasks to either the Native engine or a Worker-JVM backend.
 *
 * <p>The Native executor is the sole owner of native handles. JVM handles are
 * private synthetic values translated to the backend's positive handle; no
 * Native command, memory limit, or drain probe is ever sent with a synthetic
 * handle.</p>
 */
@Experimental
public final class CompositeTaskExecutor implements TaskExecutor, AutoCloseable {

    private final TaskExecutor nativeExecutor;
    private final java.util.Map<org.pangrova.protocol.v2.TaskKind, WorkerExecutedTaskBackend> backendsByKind;
    private final java.util.List<WorkerExecutedTaskBackend> workerBackends;
    private final java.util.Set<WorkerExecutedTaskBackend> closedBackends =
            java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
    private final ConcurrentHashMap<Long, BackendHandle> workerHandles = new ConcurrentHashMap<>();
    private final AtomicLong nextWorkerHandle = new AtomicLong(Long.MAX_VALUE / 2);

    /**
     * Creates the router over the Native executor and the installed Worker backends.
     *
     * @param nativeExecutor sole owner of Native handles
     * @param workerBackends Worker-JVM backends; two backends may not claim the same task kind
     * @throws IllegalStateException when more than one backend claims a task kind
     */
    public CompositeTaskExecutor(
            TaskExecutor nativeExecutor,
            java.util.Collection<? extends WorkerExecutedTaskBackend> workerBackends) {
        this.nativeExecutor = java.util.Objects.requireNonNull(nativeExecutor, "nativeExecutor");
        this.workerBackends = java.util.List.copyOf(
                java.util.Objects.requireNonNull(workerBackends, "workerBackends"));
        var byKind = new java.util.EnumMap<org.pangrova.protocol.v2.TaskKind, WorkerExecutedTaskBackend>(
                org.pangrova.protocol.v2.TaskKind.class);
        for (var kind : org.pangrova.protocol.v2.TaskKind.values()) {
            var owners = this.workerBackends.stream().filter(backend -> backend.supports(kind)).toList();
            if (owners.size() > 1) {
                throw new IllegalStateException(
                        "Multiple Worker backends claim task kind " + kind + "; exactly one owner is required");
            }
            if (owners.size() == 1) {
                byKind.put(kind, owners.get(0));
            }
        }
        this.backendsByKind = java.util.Collections.unmodifiableMap(byKind);
    }

    /** The actual backend owner and its positive handle behind one synthetic executor handle. */
    private record BackendHandle(WorkerExecutedTaskBackend owner, long handle) { }

    TaskExecutor nativeDelegate() {
        return nativeExecutor;
    }

    /** Returns whether the installed Worker JVM backend owns this task kind. */
    public boolean supportsWorkerTask(org.pangrova.protocol.v2.TaskKind kind) {
        return backendsByKind.containsKey(kind);
    }

    /** Whether the exact request has an installed and qualified JVM owner. */
    public boolean supportsWorkerTask(TaskRequest request) {
        var owner = backendsByKind.get(request.getTaskKind());
        return owner != null && owner.supportsRequest(request);
    }

    @Override
    public long createTask(TaskRequest request) {
        return supportsWorkerTask(request.getTaskKind())
                        || request.getTaskKind() == org.pangrova.protocol.v2.TaskKind.TASK_KIND_COMPACT_STAGE
                ? createWorkerTask(request) : nativeExecutor.createTask(request);
    }

    @Override
    public long createAdmittedTask(ValidatedTaskSubmission admission) {
        var request = admission.submission().taskRequest();
        return supportsWorkerTask(request.getTaskKind())
                        || request.getTaskKind() == org.pangrova.protocol.v2.TaskKind.TASK_KIND_COMPACT_STAGE
                ? createWorkerTask(request) : nativeExecutor.createAdmittedTask(admission);
    }

    /** Preserve the exact Worker-selected Iceberg metadata through JVM task creation. */
    public long createManagedCdc(ValidatedTaskSubmission admission,
            org.pangrova.protocol.catalog.IcebergWriteTaskContract.Head head) {
        var request = admission.submission().taskRequest();
        if (request.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_CDC_INGEST
                || request.getCdcIngest().hasRealtimeOutput()
                || !(backendsByKind.get(request.getTaskKind()) instanceof WorkerExecutedTaskBackend.ManagedCdc owner)
                || !owner.supportsRequest(request)) {
            throw new IllegalStateException("Missing original managed CDC backend");
        }
        return publishWorkerTask(owner, owner.createManaged(request, java.util.Objects.requireNonNull(head)));
    }

    private long createWorkerTask(TaskRequest request) {
        var owner = backendsByKind.get(request.getTaskKind());
        if (owner == null || !owner.supportsRequest(request)) {
            throw new IllegalStateException("No qualified Worker backend owns this task request");
        }
        return publishWorkerTask(owner, owner.create(request));
    }

    private long publishWorkerTask(WorkerExecutedTaskBackend owner, long backendHandle) {
        if (backendHandle <= 0) {
            throw new IllegalStateException("Worker-executed backend returned no positive handle");
        }
        long synthetic = nextWorkerHandle.getAndDecrement();
        workerHandles.put(synthetic, new BackendHandle(owner, backendHandle));
        return synthetic;
    }

    @Override
    public void startTask(long executorHandle) {
        BackendHandle backend = workerHandles.get(executorHandle);
        if (backend == null) {
            nativeExecutor.startTask(executorHandle);
        } else {
            backend.owner().start(backend.handle());
        }
    }

    @Override
    public void startResultTask(long executorHandle, Runnable onReady) {
        if (workerHandles.containsKey(executorHandle)) {
            throw new IllegalArgumentException("A Worker-JVM task cannot own a Native result endpoint");
        }
        nativeExecutor.startResultTask(executorHandle, onReady);
    }

    @Override
    public Optional<byte[]> releaseTask(long executorHandle) {
        BackendHandle backend = workerHandles.get(executorHandle);
        if (backend == null) {
            return nativeExecutor.releaseTask(executorHandle);
        }
        try {
            Optional<byte[]> released = backend.owner().release(backend.handle());
            workerHandles.remove(executorHandle, backend);
            return released;
        } catch (RuntimeException | Error failure) {
            // Retain the mapping so the caller can retry the same actual owner.
            throw failure;
        }
    }

    @Override
    public void cancelTask(long executorHandle) {
        BackendHandle backend = workerHandles.get(executorHandle);
        if (backend == null) {
            nativeExecutor.cancelTask(executorHandle);
        } else {
            backend.owner().cancel(backend.handle());
        }
    }

    @Override
    public byte[] executeCommand(long executorHandle, byte[] commandProto) {
        if (workerHandles.containsKey(executorHandle)) {
            throw new UnsupportedOperationException(
                    "Worker-executed tasks do not accept Native control commands");
        }
        return nativeExecutor.executeCommand(executorHandle, commandProto);
    }

    @Override
    public byte[] pushExchangeChunk(long executorHandle, byte[] metadata, byte[] data) {
        if (workerHandles.containsKey(executorHandle)) {
            throw new UnsupportedOperationException("Worker-executed tasks have no Native exchange ingress");
        }
        return nativeExecutor.pushExchangeChunk(executorHandle, metadata, data);
    }

    @Override
    public boolean isFinished(long executorHandle) {
        BackendHandle backend = workerHandles.get(executorHandle);
        return backend == null
                ? nativeExecutor.isFinished(executorHandle)
                : backend.owner().isFinished(backend.handle());
    }

    @Override
    public boolean awaitFinished(long executorHandle, int waitMillis) throws InterruptedException {
        BackendHandle backend = workerHandles.get(executorHandle);
        return backend == null
                ? nativeExecutor.awaitFinished(executorHandle, waitMillis)
                : backend.owner().awaitFinished(backend.handle(), waitMillis);
    }

    @Override
    public byte[] getTaskStatus(long executorHandle) {
        BackendHandle backend = workerHandles.get(executorHandle);
        return backend == null
                ? nativeExecutor.getTaskStatus(executorHandle)
                : backend.owner().getTaskStatus(backend.handle());
    }

    @Override
    public byte[] getTaskStats(long executorHandle) {
        BackendHandle backend = workerHandles.get(executorHandle);
        return backend == null
                ? nativeExecutor.getTaskStats(executorHandle)
                : backend.owner().getTaskStats(backend.handle());
    }

    @Override
    public java.util.List<byte[]> getTaskCommitFragments(long executorHandle) {
        BackendHandle backend = workerHandles.get(executorHandle);
        return backend == null
                ? nativeExecutor.getTaskCommitFragments(executorHandle)
                : backend.owner().getCommitFragments(backend.handle());
    }

    @Override
    public boolean isWorkerExecuted(long executorHandle) {
        return workerHandles.containsKey(executorHandle);
    }

    @Override
    public synchronized void close() {
        Throwable firstFailure = null;
        for (WorkerExecutedTaskBackend backend : workerBackends) {
            if (closedBackends.contains(backend)) {
                continue;
            }
            try {
                backend.close();
                closedBackends.add(backend);
            } catch (RuntimeException | Error failure) {
                if (firstFailure == null) {
                    firstFailure = failure;
                } else if (firstFailure != failure) {
                    firstFailure.addSuppressed(failure);
                }
            }
        }
        if (firstFailure instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (firstFailure instanceof Error error) {
            throw error;
        }
    }

}
