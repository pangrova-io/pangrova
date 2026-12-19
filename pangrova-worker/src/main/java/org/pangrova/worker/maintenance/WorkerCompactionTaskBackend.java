package org.pangrova.worker.maintenance;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.protocol.catalog.NativeLanceRewriteLease;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.WorkerTerminalTaskReports;
import org.pangrova.protocol.v2.ErrorClass;
import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionError;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.worker.catalog.WorkerNativeRewriteLease;
import org.pangrova.worker.execution.WorkerExecutedTaskBackend;
import org.pangrova.worker.file.ObjectStoreAccessorFactory;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * Bounded Worker owner of one actual connector compaction stage.
 * Neither successful staging nor a transport acknowledgement certifies a physical drain.
 * The exact stage resource lease remains owned until it actually closes; the ordinary Worker
 * release path obtains a separate compact completion receipt and settles its resource accounting.
 */
@Internal
public final class WorkerCompactionTaskBackend implements WorkerExecutedTaskBackend {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerCompactionTaskBackend.class);
    private static final long CLOSE_TIMEOUT_MS = 30_000;
    private static final long LEASE_CLOSE_POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final int MAX_ERROR_LENGTH = 4096;

    private final List<CompactionWorkerResources> providers;
    private final ThreadPoolExecutor executor;
    private final int maxSessions;
    private final Runnable closeDeployment;
    private final Supplier<MemoryArbitrator> memoryArbitrator;
    private final Supplier<NodeMemoryPool> nodeMemoryPool;
    private final Supplier<String> nativeSpillDirectory;
    private final Supplier<ObjectStoreAccessorFactory> objectStores;
    private boolean deploymentClosed;
    private final ConcurrentHashMap<Long, Session> sessions = new ConcurrentHashMap<>();
    private final AtomicLong nextHandle = new AtomicLong();
    private boolean closed;

    public WorkerCompactionTaskBackend(CompactionWorkerResources resources, int maxConcurrent, int queueCapacity) {
        this(List.of(resources), maxConcurrent, queueCapacity);
    }

    /** Creates bounded execution across the installed qualified resource providers. */
    public WorkerCompactionTaskBackend(java.util.Collection<? extends CompactionWorkerResources> providers,
            int maxConcurrent, int queueCapacity) {
        this(providers, maxConcurrent, queueCapacity, () -> {});
    }

    /** Resources borrowed by the provider (for example the stage client) outlive every physical stage. */
    public WorkerCompactionTaskBackend(java.util.Collection<? extends CompactionWorkerResources> providers,
            int maxConcurrent, int queueCapacity, Runnable closeDeployment) {
        this(providers, maxConcurrent, queueCapacity, closeDeployment, () -> null, () -> null);
    }

    /** Uses the existing Worker memory authorities, initialized before a stage may run. */
    public WorkerCompactionTaskBackend(java.util.Collection<? extends CompactionWorkerResources> providers,
            int maxConcurrent, int queueCapacity, Runnable closeDeployment,
            Supplier<MemoryArbitrator> memoryArbitrator, Supplier<NodeMemoryPool> nodeMemoryPool) {
        this(providers, maxConcurrent, queueCapacity, closeDeployment, memoryArbitrator, nodeMemoryPool, () -> "");
    }

    /** Uses the original Worker resource and configured Native spill root. */
    public WorkerCompactionTaskBackend(java.util.Collection<? extends CompactionWorkerResources> providers,
            int maxConcurrent, int queueCapacity, Runnable closeDeployment,
            Supplier<MemoryArbitrator> memoryArbitrator, Supplier<NodeMemoryPool> nodeMemoryPool,
            Supplier<String> nativeSpillDirectory) {
        this(providers, maxConcurrent, queueCapacity, closeDeployment, memoryArbitrator, nodeMemoryPool,
                nativeSpillDirectory, () -> null);
    }

    /** Explicitly installed original rewrite roles borrow the same deployment-owned filesystem SPI. */
    public WorkerCompactionTaskBackend(java.util.Collection<? extends CompactionWorkerResources> providers,
            int maxConcurrent, int queueCapacity, Runnable closeDeployment,
            Supplier<MemoryArbitrator> memoryArbitrator, Supplier<NodeMemoryPool> nodeMemoryPool,
            Supplier<String> nativeSpillDirectory, Supplier<ObjectStoreAccessorFactory> objectStores) {
        this.objectStores = Objects.requireNonNull(objectStores, "Original Worker filesystem factory");
        this.closeDeployment = Objects.requireNonNull(closeDeployment, "compaction deployment close");
        this.memoryArbitrator = Objects.requireNonNull(memoryArbitrator, "Worker memory arbitrator");
        this.nodeMemoryPool = Objects.requireNonNull(nodeMemoryPool, "Worker node memory pool");
        this.nativeSpillDirectory = Objects.requireNonNull(nativeSpillDirectory, "Worker Native spill directory");
        this.providers = List.copyOf(Objects.requireNonNull(providers, "qualified compaction providers"));
        if (this.providers.isEmpty() || maxConcurrent <= 0 || queueCapacity <= 0) {
            throw new IllegalArgumentException("Compaction execution requires bounded positive concurrency and queue");
        }
        this.maxSessions = Math.addExact(maxConcurrent, queueCapacity);
        executor = new ThreadPoolExecutor(maxConcurrent, maxConcurrent, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueCapacity), runnable -> {
                    Thread thread = new Thread(runnable, "worker-compaction-stage");
                    thread.setDaemon(true);
                    return thread;
                }, new ThreadPoolExecutor.AbortPolicy());
    }

    @Override public boolean supports(TaskKind taskKind) {
        return taskKind == TaskKind.TASK_KIND_COMPACT_STAGE;
    }

    @Override public boolean supportsRequest(TaskRequest request) {
        if (!supports(request.getTaskKind())) return false;
        CanonicalTaskRequests.validateForAdmission(request);
        return select(request, CompactionStageCodec.decodeTask(request)).isPresent();
    }

    @Override public synchronized long create(TaskRequest request) {
        if (closed || sessions.size() >= maxSessions || !supports(request.getTaskKind())) {
            throw new IllegalStateException("No qualified bounded compaction stage owner is available");
        }
        CanonicalTaskRequests.validateForAdmission(request);
        var work = CompactionStageCodec.decodeTask(request);
        var resources = select(request, work).orElseThrow(
                () -> new IllegalStateException("No qualified compaction stage owner is available"));
        long handle = nextHandle.incrementAndGet();
        sessions.put(handle, new Session(request, work, resources));
        return handle;
    }

    /** Exactly one provider must claim the request; preserve that owner through release. */
    private Optional<CompactionWorkerResources> select(TaskRequest request, CompactionStageCodec.Work work) {
        CompactionWorkerResources selected = null;
        for (var candidate : providers) {
            if (!candidate.supports(request, work)) continue;
            if (selected != null) throw new IllegalStateException("Multiple compaction resources own the same request");
            selected = candidate;
        }
        return Optional.ofNullable(selected);
    }

    @Override public void start(long handle) { requireSession(handle).start(); }

    @Override public boolean isFinished(long handle) { return requireSession(handle).isFinished(); }

    @Override public boolean awaitFinished(long handle, int waitMillis) throws InterruptedException {
        var session = requireSession(handle);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0, waitMillis));
        return session.awaitTerminal(deadline);
    }

    @Override public byte[] getTaskStatus(long handle) {
        return requireSession(handle).requireStatus().toByteArray();
    }

    /** Optional host-local telemetry of the exact Native child, never stage or drain evidence. */
    @Override public byte[] getTaskStats(long handle) {
        var session = requireSession(handle);
        session.requireStatus();
        var observed = session.nativeSortStats;
        if (observed == null) {
            throw new UnsupportedOperationException("Compaction stage has no observed Native sort statistics");
        }
        return observed.toByteArray();
    }

    @Override public void cancel(long handle) { requireSession(handle).cancel(); }

    @Override public List<byte[]> getCommitFragments(long handle) {
        requireSession(handle).requireStatus();
        // The exact staged inventory is the compaction receipt, never a DML commit fragment.
        return List.of();
    }

    @Override public Optional<byte[]> release(long handle) {
        Session session = sessions.get(handle);
        if (session == null) return Optional.empty();
        byte[] receipt = session.drainReceipt();
        sessions.remove(handle, session);
        return Optional.of(receipt);
    }

    @Override public synchronized void close() {
        closed = true;
        // Stop every admitted stage before propagating any provider error. A failed
        // cancellation still leaves the executor and deployment owned for joined retry.
        var cancellations = sessions.values().stream()
                .<Runnable>map(session -> session::cancel)
                .toArray(Runnable[]::new);
        ResourceCloser.closeAll(null, cancellations);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(CLOSE_TIMEOUT_MS);
        // Keep the actual executor available for retained resource-close retries. Seal it only
        // once every session has really exited; failure leaves the owned backend retryable.
        for (var session : sessions.values()) {
            try {
                if (!session.awaitTerminal(deadline)) {
                    throw new IllegalStateException("Compaction stage leases have not drained");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted awaiting compaction stage leases", interrupted);
            }
        }
        ExecutorDrain.shutdownAndAwait(executor,
                Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())));
        sessions.clear();
        if (!deploymentClosed) {
            closeDeployment.run();
            deploymentClosed = true;
        }
    }

    private Session requireSession(long handle) {
        var session = sessions.get(handle);
        if (session == null) throw new IllegalStateException("Unknown compaction stage handle");
        return session;
    }

    /** Keeps the host Arrow owner with the same original physical lease until both really close. */
    private final class ScopedLease implements CompactionWorkerResources.Lease {
        private final TaskRequest request;
        private final CompactionWorkerResources.Lease physical;
        private WorkerCompactionNativeResources nativeResources;
        private volatile WorkerLanceRewriteResources nativeRewrite;
        private boolean physicalClosed;

        private ScopedLease(TaskRequest request, CompactionWorkerResources.Lease physical) {
            this.request = request;
            this.physical = physical;
        }

        @Override public void requireActive() {
            physical.requireActive();
        }

        /** The Worker's cancellation reaches the provider stage, not only the host thread. */
        @Override public void cancel() {
            var rewrite = nativeRewrite;
            if (rewrite != null) rewrite.cancel();
            physical.cancel();
        }

        @Override public org.pangrova.connector.api.compaction.CompactionStage.Receipt stage(
                org.pangrova.connector.api.compaction.CompactionStage.Attempt attempt, Runnable requireActive) {
            var budget = physical.nativeSortBudget();
            Optional<NativeLanceRewriteLease.Budget> rewrite = physical instanceof NativeLanceRewriteLease role
                    ? role.nativeRewriteBudget() : Optional.empty();
            if (rewrite.isPresent()) {
                if (budget.isPresent() || !(physical instanceof WorkerNativeRewriteLease local)) {
                    throw new IllegalStateException(
                            "Native rewrite requires its exclusive original Worker-local lease");
                }
                requireActive.run();
                nativeRewrite = WorkerLanceRewriteResources.open(rewrite.orElseThrow(), request,
                        local.originalNativeStorageBinding(), nativeSpillDirectory.get(),
                        nodeMemoryPool.get(), memoryArbitrator.get(), objectStores.get());
                requireActive.run();
                return local.stage(attempt, requireActive, nativeRewrite);
            }
            if (budget.isEmpty()) {
                return physical.stage(attempt, requireActive);
            }
            requireActive.run();
            nativeResources = WorkerCompactionNativeResources.open(budget.orElseThrow(), request,
                    nativeSpillDirectory.get(), nodeMemoryPool.get(), memoryArbitrator.get());
            requireActive.run();
            return physical.stage(attempt, requireActive, nativeResources);
        }

        private NativeTaskStats nativeSortStats() {
            return nativeResources == null ? null : nativeResources.statistics();
        }

        @Override public void close() {
            if (nativeResources != null) nativeResources.joinNative();
            if (nativeRewrite != null) nativeRewrite.joinNative();
            if (!physicalClosed) {
                physical.close();
                physicalClosed = true;
            }
            if (nativeResources != null) {
                nativeResources.close();
                nativeResources = null;
            }
            if (nativeRewrite != null) {
                nativeRewrite.close();
                nativeRewrite = null;
            }
        }
    }

    private final class Session {
        private final TaskRequest request;
        private final CompactionStageCodec.Work work;
        private final CompactionWorkerResources resources;
        private final CountDownLatch terminal = new CountDownLatch(1);
        private volatile boolean cancelled;
        private boolean started;
        private Runnable queuedRun;
        private boolean closingLease;
        private Thread runner;
        private volatile CompactionWorkerResources.Lease activeLease;
        private CompactionWorkerResources.Lease retainedLease;
        private TaskReport pending;
        private volatile TaskReport status;
        private NativeTaskStats nativeSortStats;

        private Session(TaskRequest request, CompactionStageCodec.Work work, CompactionWorkerResources resources) {
            this.request = request;
            this.work = work;
            this.resources = resources;
        }

        private synchronized void start() {
            if (status != null) return;
            if (started) throw new IllegalStateException("Compaction stage was already started");
            queuedRun = () -> ExecutorDrain.runOwned(executor, this::run);
            try {
                executor.execute(queuedRun);
                started = true;
            } catch (RuntimeException rejected) {
                queuedRun = null;
                pending = failed(rejected);
                publishIfJoined();
                throw rejected;
            }
        }

        /**
         * Cancels the provider stage before interrupting the runner.
         *
         * <p>Interrupting the host thread alone is not enough. A connector can run part of its rewrite on
         * an executor the interrupted thread never joins, so without the lease's own cancellation the stage
         * keeps producing data files after this Worker has reported {@code CANCELLED}. The hook is invoked
         * outside this monitor so a provider cannot block Worker state transitions.</p>
         */
        private void cancel() {
            var target = claimCancellation();
            if (target == null) return;
            try {
                if (target.lease() != null) target.lease().cancel();
            } finally {
                interruptOriginalRunner(target.runner());
            }
        }

        private record CancellationTarget(Thread runner, CompactionWorkerResources.Lease lease) {}

        private synchronized CancellationTarget claimCancellation() {
            if (status != null) return null;
            cancelled = true;
            if (runner == null) {
                // Remove only this exact not-yet-entered invocation. The task
                // may already have been dequeued, in which case run() observes
                // its terminal state before opening a resource lease.
                if (queuedRun != null) {
                    executor.remove(queuedRun);
                    queuedRun = null;
                }
                pending = cancelled();
                // Cancellation never waits behind connector I/O or claims closure of a live lease.
                publishIfJoined();
                return null;
            }
            return new CancellationTarget(runner, activeLease);
        }

        private synchronized void interruptOriginalRunner(Thread original) {
            // The same executor thread may already have retired this invocation.
            if (runner == original) original.interrupt();
        }

        private void requireActive() {
            if (cancelled || Thread.currentThread().isInterrupted()
                    || request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
                throw new IllegalStateException("Compaction stage is cancelled or its original deadline expired");
            }
        }

        private void run() {
            synchronized (this) {
                queuedRun = null;
                if (status != null) return;
                runner = Thread.currentThread();
            }
            CompactionWorkerResources.Lease opened = null;
            TaskReport candidate;
            try {
                requireActive();
                var scoped = new ScopedLease(request,
                        Objects.requireNonNull(resources.open(request, work), "compaction stage lease"));
                opened = scoped;
                // Published before staging so a cancellation that arrives mid-provider reaches the lease;
                // the monitor below drops the reference once no runner can observe it.
                activeLease = opened;
                var receipt = WorkerCompactionStage.executeLeased(work, opened, this::requireActive);
                nativeSortStats = scoped.nativeSortStats();
                candidate = CompactionStageCodec.stageReport(request, receipt);
            } catch (RuntimeException | Error failure) {
                candidate = failed(failure);
                LOG.warn("event=compaction_stage_failed taskId={}", request.getAttempt().getTaskId(), failure);
            }
            synchronized (this) {
                runner = null;
                activeLease = null;
                retainedLease = opened;
                pending = cancelled ? cancelled() : candidate;
            }
            var closing = claimLeaseClose();
            if (closing != null) closeLease(closing);
        }

        /** Only state transitions hold this monitor; actual lease close runs on the bounded executor. */
        private synchronized boolean publishIfJoined() {
            if (status != null) return true;
            if (runner != null || pending == null || retainedLease != null || closingLease) return false;
            status = cancelled ? cancelled() : pending;
            pending = null;
            terminal.countDown();
            return true;
        }

        private synchronized CompactionWorkerResources.Lease claimLeaseClose() {
            if (publishIfJoined() || runner != null || pending == null || closingLease) return null;
            closingLease = true;
            return retainedLease;
        }

        private void closeLease(CompactionWorkerResources.Lease lease) {
            boolean joined = false;
            try {
                lease.close();
                joined = true;
            } catch (RuntimeException | Error failure) {
                LOG.warn("event=compaction_stage_lease_close_pending taskId={}",
                        request.getAttempt().getTaskId(), failure);
            } finally {
                synchronized (this) {
                    if (joined) retainedLease = null;
                    closingLease = false;
                    publishIfJoined();
                }
            }
        }

        private boolean isFinished() {
            if (status != null) return true;
            var closing = claimLeaseClose();
            if (closing != null) {
                try {
                    executor.execute(() -> ExecutorDrain.runOwned(executor, () -> closeLease(closing)));
                } catch (RuntimeException rejected) {
                    synchronized (this) {
                        closingLease = false;
                    }
                    // Saturation never turns retained resources into an exit. A bounded later
                    // poll or retirement may retry the exact lease without replacing it.
                }
            }
            return status != null;
        }

        /** A poll timeout is not physical drain; revisit the retained lease until the caller's deadline. */
        private boolean awaitTerminal(long deadline) throws InterruptedException {
            while (!isFinished()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) return false;
                if (terminal.await(Math.min(remaining, LEASE_CLOSE_POLL_NANOS), TimeUnit.NANOSECONDS)) {
                    return true;
                }
            }
            return true;
        }

        private TaskReport requireStatus() {
            if (!isFinished()) throw new IllegalStateException("Compaction stage has not actually closed its lease");
            return status;
        }

        private byte[] drainReceipt() {
            var report = requireStatus();
            if (report.hasCompactionStageReceipt()) {
                // This reports Worker release only after the actual SDK/Native stage scope has exited.
                return TaskReport.newBuilder().setAttempt(request.getAttempt())
                        .setState(TaskState.TASK_STATE_FINISHED)
                        .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED)
                        .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_WORKER_TASK_COMPLETED)
                        .build().toByteArray();
            }
            return CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(report).toByteArray();
        }

        private TaskReport cancelled() {
            return failure(TaskState.TASK_STATE_CANCELLED, ErrorClass.ERROR_CLASS_CANCELLED,
                    "TASK_CANCELLED", "Compaction stage was cancelled by the control plane");
        }

        private TaskReport failed(Throwable error) {
            return failure(TaskState.TASK_STATE_FAILED, ErrorClass.ERROR_CLASS_INTERNAL,
                    "COMPACTION_STAGE_FAILED", error.getMessage() == null
                            ? error.getClass().getSimpleName() : error.getMessage());
        }

        private TaskReport failure(TaskState state, ErrorClass kind, String code, String detail) {
            String message = detail.isBlank() ? code : detail;
            if (message.length() > MAX_ERROR_LENGTH) message = message.substring(0, MAX_ERROR_LENGTH);
            return WorkerTerminalTaskReports.unsuccessfulWithError(request, state, ExecutionError.newBuilder()
                    .setErrorClass(kind).setCode(code).setMessage(message)
                    .setFailedComponent("worker-compaction-stage").build(), null).toBuilder()
                    .setExecutionDrainState(
                            ExecutionDrainState.EXECUTION_DRAIN_STATE_ADMISSION_CLOSED_WITHOUT_NATIVE_OWNER)
                    .build();
        }
    }
}
