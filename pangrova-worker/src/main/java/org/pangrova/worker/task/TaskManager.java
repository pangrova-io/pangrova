package org.pangrova.worker.task;

import org.pangrova.worker.task.admission.LanceMaintenanceTaskPort;
import org.pangrova.worker.task.admission.TaskAdmissionAuthority;
import org.pangrova.worker.task.admission.TaskAdmissionProof;
import org.pangrova.worker.task.admission.WorkerAdmissionFences;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.IcebergReadTaskContract;
import org.pangrova.protocol.catalog.IcebergWriteTaskContract;
import org.pangrova.protocol.catalog.PaimonReadTaskContract;
import org.pangrova.protocol.catalog.PaimonWriteTaskContract;
import org.pangrova.protocol.catalog.TableFreeReadTaskContract;
import org.pangrova.protocol.enums.ReportedTaskState;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.enums.ControlEpochFenceReason;
import org.pangrova.worker.enums.TaskAdmissionAuthorityReason;
import org.pangrova.worker.enums.TaskAdmissionOwnerKind;
import org.pangrova.worker.enums.TaskAdmissionReason;
import org.pangrova.worker.exception.ControlEpochFenceException;
import org.pangrova.worker.exception.TaskAdmissionAuthorityException;
import org.pangrova.worker.exception.TaskAdmissionException;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.rest.task.ValidatedTaskSubmission;

import org.pangrova.worker.task.memory.TaskMemoryRequestor;
import org.pangrova.worker.enums.TaskState;
import org.pangrova.worker.task.state.TaskStateTransitions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;

import org.pangrova.common.concurrency.ExecutorDrain;
import org.pangrova.common.concurrency.ThreadSafe;

/**
 * Worker-side task lifecycle manager with state machine enforcement.
 * <p>Concurrency strategy: ConcurrentHashMap for task registry,
 * AtomicReference per state, AtomicLong IDs, and volatile callbacks.</p>
 */
@ThreadSafe
public class TaskManager implements AutoCloseable, LanceMaintenanceTaskPort {

    private static final Logger LOG = LoggerFactory.getLogger(TaskManager.class);

    static final int MAX_TRACKED_TASKS = 50_000;

    final WorkerTaskRegistry tasks;
    private final TaskLifecycleMetrics lifecycleMetrics;

    /** Bounded exact admissions survive task-resource cleanup until their deadlines. */
    final TaskAdmissionRegistry taskAdmissions = new TaskAdmissionRegistry(
            MAX_TRACKED_TASKS, java.time.Clock.systemUTC());
    private final org.pangrova.common.lifecycle.ProcessIncarnationStore admissionIncarnation;

    public org.pangrova.protocol.execution.identity.WorkerExecutionIdentity workerExecutionIdentity() {
        return admissionFences.currentOwner().workerExecutionIdentity();
    }

    /** Live process and owner checks borrowed by trusted read qualification at Worker startup. */
    public WorkerAdmissionFences.CurrentOwner currentAdmissionOwner() {
        return admissionFences.currentOwner();
    }

    @Override
    public WorkerAdmissionFences.CurrentOwner currentOwner() {
        return currentAdmissionOwner();
    }

    void verifyWorkerExecutionIdentity(org.pangrova.protocol.v2.TaskAttemptId attempt) {
        if (!attempt.hasWorkerExecutionIdentity()
                || !attempt.getWorkerExecutionIdentity().equals(workerExecutionIdentity().toProto())) {
            throw new TaskAdmissionException(TaskAdmissionReason.IDENTITY_CONFLICT,
                    "Task target does not match this Worker execution incarnation");
        }
    }

    boolean retiredWorkerExecutionIdentity(org.pangrova.protocol.v2.TaskAttemptId attempt) {
        if (!attempt.hasWorkerExecutionIdentity()) return false;
        var identity = org.pangrova.protocol.execution.identity.WorkerExecutionIdentity.from(
                attempt.getWorkerExecutionIdentity());
        return admissionIncarnation.isRetired(new org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity(
                identity.admissionDomainId(), identity.incarnationId()));
    }

    /** Resolves the admitted local execution/result ID, or null if not admitted. */
    public String resolveWorkerTaskId(String coordinatorTaskId) {
        if (coordinatorTaskId == null) {
            return null;
        }
        return taskAdmissions.resolve(coordinatorTaskId);
    }

    final TaskLifecycleManager lifecycleManager;
    final TaskStatusCollector statusCollector;
    final TaskLifecycleManager.LifecycleCallback lifecycleCallback;
    private final org.pangrova.worker.execution.TaskExecutor taskExecutor;
    private final TaskManagerContext deps;

    volatile TenantExecutionQuotaEnforcer quotaEnforcer;

    /**
     * Injects the NativeWriteExecutor for per-task commit metadata isolation.
     * Called during bootstrap after the write executor is constructed.
     */
    public void setWriteExecutor(org.pangrova.worker.write.NativeWriteExecutor executor) {
        if (lifecycleManager != null) {
            lifecycleManager.setWriteExecutor(executor);
        }
    }

    /**
     * Optional cancellation propagator that fans a cancel signal across every
     * task belonging to the same query. Injected during bootstrap; when set,
     * task submission/completion deltas are mirrored into the query index.
     */
    volatile QueryCancellationPropagator cancellationPropagator;

    private volatile Consumer<String> completionCallback;

    volatile TaskStatusReporter autoFinishReporter;

    private volatile org.pangrova.worker.task.admission.MaterializationReadVerifier materializationReadVerifier;
    private volatile org.pangrova.worker.task.admission.MaterializationEmptyVerifier materializationEmptyVerifier;
    public synchronized void installMaterializationEmptyVerifier(
            org.pangrova.worker.task.admission.MaterializationEmptyVerifier verifier) {
        if (materializationEmptyVerifier!=null) throw new IllegalStateException("Materialization empty verifier installed twice");
        materializationEmptyVerifier=java.util.Objects.requireNonNull(verifier);
    }

    public synchronized void installMaterializationReadVerifier(
            org.pangrova.worker.task.admission.MaterializationReadVerifier verifier) {
        if (materializationReadVerifier != null) throw new IllegalStateException("Materialization reader role already installed");
        materializationReadVerifier = java.util.Objects.requireNonNull(verifier);
    }

    volatile org.pangrova.worker.cache.RecentFileAccessTracker recentFileAccessTracker;

    final TaskDrainExecutor drainExecutor;
    private static final int MAX_CONCURRENT_TASK_SETUPS = 64;
    private static final int MAX_QUEUED_TASK_SETUPS = 64;
    private static final long TASK_SETUP_DRAIN_TIMEOUT_MS = 30_000;

    private final java.util.concurrent.ExecutorService taskSetupExecutor =
            org.pangrova.common.concurrency.ManagedExecutorFactory.newBoundedThreadPool(
                    "worker-task-setup", MAX_CONCURRENT_TASK_SETUPS, MAX_QUEUED_TASK_SETUPS);
    private final java.util.concurrent.Semaphore taskSubmissionBytes =
            new java.util.concurrent.Semaphore(SubmitTaskRequest.MAX_HTTP_BODY_BYTES);

    private final TaskSubmissionHandler submissionHandler;
    private final WorkerTaskCancellation cancellation;
    private final TaskAdmissionControl admissionControl = new TaskAdmissionControl(this);
    private volatile SourcePreparationControl sourcePreparationControl;
    private final WorkerAdmissionFences admissionFences;
    private volatile TaskAdmissionAuthority metaTaskAdmissionAuthority;

    /**
     * Full wiring constructor — accepts all dependencies via parameter object.
     *
     * @param deps               grouped dependencies (reporter, buffers, executor)
     * @param workerId           identifier of this worker node for status reporting
     * @param lifecycleMetrics   owner of the task lifecycle instruments
     */
    public TaskManager(TaskManagerContext deps, String workerId,
                       org.pangrova.common.lifecycle.ProcessIncarnationStore admissionIncarnation,
                       TaskLifecycleMetrics lifecycleMetrics) {
        this.admissionIncarnation = checkNotNull(admissionIncarnation, "admissionIncarnation");
        admissionFences = new WorkerAdmissionFences(admissionIncarnation);
        checkNotNull(deps, "deps must not be null");
        checkNotNull(workerId, "workerId must not be null");
        this.lifecycleMetrics = checkNotNull(lifecycleMetrics, "lifecycleMetrics");
        this.tasks = new WorkerTaskRegistry(MAX_TRACKED_TASKS, lifecycleMetrics);
        this.deps = deps;
        TaskMemoryRequestor memoryRequestor = new TaskMemoryRequestor(
                deps.resourceManager().getMemoryArbitrator(), deps.nodeMemoryPool());
        this.statusCollector = new TaskStatusCollector(deps.reporter(), workerId);
        this.lifecycleManager = new TaskLifecycleManager(
                deps, memoryRequestor, statusCollector);
        this.lifecycleCallback = buildLifecycleCallback();
        this.taskExecutor = deps.taskExecutor();
        this.drainExecutor = new TaskDrainExecutor(tasks, lifecycleManager,
                taskId -> cancelTask(taskId));
        this.submissionHandler = new TaskSubmissionHandler(this);
        this.cancellation = new WorkerTaskCancellation(tasks, lifecycleManager, lifecycleCallback);
    }

    /**
     * Creates a TaskManager with state-machine only — no execution pipeline.
     * Used by WorkerHttpServer wiring where only task submission tracking
     * and HTTP routing are needed, without native engine execution.
     */
    public static TaskManager forHttpWiringOnly() {
        try {
            return new TaskManager(org.pangrova.common.lifecycle.ProcessIncarnationStore.open(
                    java.nio.file.Files.createTempDirectory("pangrova-http-wiring-admission-")),
                    TaskLifecycleMetrics.disabled());
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    /**
     * Releases thread pools and pipeline resources.
     * Must be called during worker shutdown to prevent thread/memory leaks
     * in long-running JVM processes (e.g., E2E test suites in single-fork mode).
     */
    @Override
    public void close() {
        fenceAdmission();
        taskSetupExecutor.shutdown();
        TaskAdmissionRollback.release(
                () -> {
                    var preparation = sourcePreparationControl;
                    if (preparation == null) return;
                    try {
                        preparation.close();
                    } catch (Exception failure) {
                        throw new IllegalStateException("Source preparation shutdown has not joined", failure);
                    }
                },
                () -> {
                    // Queued setup can leave a rollback owner as its last action.
                    // Join the producing callbacks before taking the cleanup sweep.
                    ExecutorDrain.shutdownAndAwait(taskSetupExecutor, TASK_SETUP_DRAIN_TIMEOUT_MS);
                    TaskAdmissionRollback.retryRetained(tasks);
                });
        // Only a completed handoff belongs to execution retirement. A failed
        // rollback or an unresolved admission must retain the control plane.
        taskAdmissions.sealAndAwaitAdmissions();
        TaskManagerShutdown.close(deps, taskExecutor, lifecycleManager, lifecycleCallback,
                java.util.List.copyOf(tasks.values()));
        if (deps == null) admissionIncarnation.closeAfterDrain(() -> {});
    }

    /**
     * Internal constructor for state-machine-only mode (no execution pipeline).
     */
    TaskManager(org.pangrova.common.lifecycle.ProcessIncarnationStore admissionIncarnation,
                TaskLifecycleMetrics lifecycleMetrics) {
        this.admissionIncarnation = checkNotNull(admissionIncarnation, "admissionIncarnation");
        admissionFences = new WorkerAdmissionFences(admissionIncarnation);
        this.lifecycleMetrics = checkNotNull(lifecycleMetrics, "lifecycleMetrics");
        this.tasks = new WorkerTaskRegistry(MAX_TRACKED_TASKS, lifecycleMetrics);
        this.deps = null;
        this.lifecycleManager = null;
        this.statusCollector = null;
        this.taskExecutor = null;
        this.lifecycleCallback = buildLifecycleCallback();
        this.drainExecutor = new TaskDrainExecutor(tasks, null,
                taskId -> cancelTask(taskId));
        this.submissionHandler = new TaskSubmissionHandler(this);
        this.cancellation = new WorkerTaskCancellation(tasks, lifecycleManager, lifecycleCallback);
    }

    /**
     * Sets the per-tenant quota enforcer. Called during bootstrap after
     * TenantResourceTracker is initialized.
     */
    public void setQuotaEnforcer(TenantExecutionQuotaEnforcer enforcer) {
        this.quotaEnforcer = enforcer;
        if (lifecycleManager != null) {
            lifecycleManager.setQuotaEnforcer(enforcer);
        }
    }

    /**
     * Injects the {@link QueryCancellationPropagator} used to fan cancel signals
     * across tasks belonging to the same query.
     */
    public void setCancellationPropagator(QueryCancellationPropagator propagator) {
        this.cancellationPropagator = propagator;
    }

    public QueryCancellationPropagator cancellationPropagator() {
        return cancellationPropagator;
    }

    /** Binds one Worker-owned source runtime before its private HTTP listener starts. */
    public synchronized void configureSourcePreparations(org.pangrova.worker.copy.CopyStageLeases leases) {
        if (sourcePreparationControl != null) {
            if (!sourcePreparationControl.uses(leases)) {
                throw new IllegalStateException("Source runtime is already bound");
            }
            return;
        }
        var pool = deps == null ? null : deps.nodeMemoryPool();
        if (deps != null && pool == null) {
            throw new IllegalStateException("Source preparation requires node memory admission");
        }
        sourcePreparationControl = new SourcePreparationControl(this, leases, pool);
    }

    public org.pangrova.protocol.v2.SourcePreparationResult prepareSource(
            org.pangrova.protocol.rest.copy.preparation.SourcePreparationEnvelope request) throws java.io.IOException {
        var preparation = java.util.Objects.requireNonNull(sourcePreparationControl, "Source preparation runtime");
        return preparation.execute(request);
    }

    SourcePreparationControl sourcePreparations() { return sourcePreparationControl; }

    /** Direct canonical submission for in-process Worker execution. */
    public String submitTask(SubmitTaskRequest request) {
        requireDirectSubmission(request);
        if (metaTaskAdmissionAuthority != null) {
            verifyTaskAdmission(request.taskRequest());
        }
        return submissionHandler.submitTask(request);
    }

    /** Observes the actual admission without transferring or cancelling its ownership. */
    public interface TaskAdmission {
        boolean first();

        boolean completed();

        java.util.concurrent.CompletionStage<String> completion();
    }

    /** Acquires a Worker-local body lease that can be handed to the setup executor. */
    public TaskBodyAdmission admitTaskBody() {
        return new TaskBodyAdmission(taskSubmissionBytes);
    }

    /** The same byte allowance covers HTTP decode, queueing and running setup. */
    public static final class TaskBodyAdmission implements AutoCloseable {
        private final java.util.concurrent.Semaphore capacity;
        private int bytes;
        private boolean ingressClosed;

        private TaskBodyAdmission(java.util.concurrent.Semaphore capacity) {
            this.capacity = capacity;
        }

        /** Reserves a declared length or the next observed length before parsing more bytes. */
        public void reserve(int length) {
            if (ingressClosed) throw new IllegalStateException("Task body admission is no longer accepting bytes");
            if (length <= bytes) return;
            if (!capacity.tryAcquire(length - bytes)) {
                throw new org.pangrova.worker.exception.TaskAdmissionException(
                        org.pangrova.worker.enums.TaskAdmissionReason.CAPACITY,
                        "Worker lacks task submission byte capacity");
            }
            bytes = length;
        }

        @Override
        public void close() {
            if (!ingressClosed) {
                ingressClosed = true;
                release();
            }
        }

        private void release() {
            capacity.release(bytes);
            bytes = 0;
        }
    }

    /** Submits a validated network task after requiring the configured Meta selection proof. */
    public TaskAdmission submitValidatedTask(
            ValidatedTaskSubmission request, TaskBodyAdmission body) {
        requireDirectSubmission(request.submission());
        if (metaTaskAdmissionAuthority != null) {
            verifyTaskAdmission(request.submission().taskRequest());
        }
        return submissionHandler.submitValidatedTask(request, body);
    }

    private static void requireDirectSubmission(SubmitTaskRequest request) {
        if (!request.taskApproval().isEmpty()) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Detached task approval requires the selected Meta network admission");
        }
    }

    /** Checks the actual network envelope through this manager's own selected Meta channel. */
    public NetworkAdmission verifyNetworkAdmission(SubmitTaskRequest request, TaskAdmissionAuthority selected) {
        var authority = metaTaskAdmissionAuthority;
        if (authority == null || selected != authority) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Network admission requires the selected Meta task authority");
        }
        var task = request.taskRequest();
        var approval = request.taskApproval();
        if (org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(request.taskRequest())
                != approval.startsWith(SubmitTaskRequest.REMOTE_SHUFFLE_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Remote Shuffle requires its own partition approval");
        }
        TaskAdmissionProof proof;
        if(org.pangrova.protocol.catalog.LanceQualityTaskContract.candidate(task)
                !=approval.startsWith(org.pangrova.protocol.catalog.LanceQualityTaskContract.MARKER))
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Lance quality requires its original borrowed child approval");
        boolean ordinaryScalar=org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.candidate(task);
        if(ordinaryScalar!=approval.startsWith(SubmitTaskRequest.ORDINARY_LANCE_SCALAR_PREFIX))
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Different ordinary Lance scalar read approval");
        boolean datasetFlight=org.pangrova.protocol.catalog.DatasetBlobFlightTask.candidate(task);
        if(datasetFlight!=approval.startsWith(SubmitTaskRequest.DATASET_BLOB_FLIGHT_PREFIX))
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Dataset Flight requires the original retained dispatch");
        boolean protectedLance=org.pangrova.protocol.catalog.ProtectedLanceTaskContract.candidate(task);
        if(protectedLance!=approval.startsWith(SubmitTaskRequest.PROTECTED_LANCE_READ_PREFIX))
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Protected Lance requires its original signed query window");
        if (PaimonReadTaskContract.isCandidate(task) != SubmitTaskRequest.isPaimonRead(approval)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Paimon reads need their exclusive Meta approval");
        }
        if (task.getSplitsList().stream().anyMatch(
                org.pangrova.protocol.catalog.ExternalLanceReadQualification::isCandidate)
                != approval.startsWith(SubmitTaskRequest.EXTERNAL_LANCE_READ_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "External Lance needs its exclusive Meta approval");
        }
        if (org.pangrova.protocol.catalog.MaterializationReaderTaskContract.isCandidate(task)
                != approval.startsWith(SubmitTaskRequest.MATERIALIZATION_READER_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Private published generation requires its original reader pin");
        }
        if (org.pangrova.protocol.catalog.MaterializationTaskContract.isPrivateOutput(task)
                != org.pangrova.protocol.catalog.MaterializationTaskContract.isApproval(approval)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Private generation requires its original materialization approval");
        }
        if (org.pangrova.protocol.catalog.LanceOrdinaryAdmission.isOrdinary(task)
                != approval.startsWith(SubmitTaskRequest.LANCE_ORDINARY_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Ordinary Lance files require their own Meta approval");
        }
        if ((task.hasCdcIngest() && !task.getCdcIngest().hasRealtimeOutput())
                != approval.startsWith(SubmitTaskRequest.ICEBERG_CDC_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Iceberg CDC requires its own original approval");
        }
        if (task.getCdcIngest().hasRealtimeOutput()
                != approval.startsWith(SubmitTaskRequest.REALTIME_EVENT_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Events require their exclusive Meta approval");
        }
        if (org.pangrova.protocol.catalog.GenerationTaskContract.candidate(task)
                != approval.startsWith(SubmitTaskRequest.GENERATION_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED, "Generation approval required");
        }
        if (approval.startsWith(SubmitTaskRequest.GENERATION_PREFIX)) {
            if (!(authority instanceof TaskAdmissionAuthority.Generation scoped) || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED, "No generation authority");
            }
            org.pangrova.protocol.catalog.GenerationTaskContract.output(task);
            var seal = CanonicalTaskAdmissionSeals.create(task);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = scoped.verifyGeneration(seal, approval);
            if (proof == null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED, "Unselected generation page");
            }
        } else if (approval.isEmpty()) {
            requireUnsignedAllowed(task);
            var seal = CanonicalTaskAdmissionSeals.create(task);
            CanonicalTaskAdmissionSeals.validate(seal, seal.getAttempt().getTaskId());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = authority.verify(seal);
        } else if(approval.startsWith(org.pangrova.protocol.catalog.LanceQualityTaskContract.MARKER)){
            if(!(authority instanceof TaskAdmissionAuthority.LanceQuality scoped) || request.copySourceRead()!=null)
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing original Lance quality authority");
            org.pangrova.protocol.catalog.LanceQualityTaskContract.require(task,approval);
            var seal=CanonicalTaskAdmissionSeals.create(task);
            verifyWorkerExecutionIdentity(task.getAttempt());verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof=scoped.verifyLanceQuality(seal,approval);
            if(proof==null || proof.lanceQuality().isEmpty())throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"No original Lance quality worker input");
        } else if(ordinaryScalar){
            if(!(authority instanceof TaskAdmissionAuthority.OrdinaryLance scoped) || request.copySourceRead()!=null)
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing ordinary scalar Lance authority");
            org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.require(task,approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = scoped.verifyOrdinaryLance(request);
            if(proof==null || proof.ordinaryScalar().isEmpty())throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"No original ordinary scalar worker input");
        } else if(approval.startsWith(SubmitTaskRequest.DATASET_SNAPSHOT_SCAN_PREFIX)){
            if(!(authority instanceof TaskAdmissionAuthority.DatasetSnapshotScan scoped) || request.copySourceRead()!=null)
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing original Dataset SDK authority");
            var original=org.pangrova.protocol.catalog.DatasetSnapshotScanTask.require(task,approval);
            var seal=CanonicalTaskAdmissionSeals.create(task);
            verifyWorkerExecutionIdentity(task.getAttempt());verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof=scoped.verifyDatasetSnapshotScan(seal,approval);
            if(proof==null)throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Dataset SDK scan was not selected");
        } else if(datasetFlight){
            if(!(authority instanceof TaskAdmissionAuthority.DatasetBlobFlight scoped) || request.copySourceRead()!=null)
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing original Dataset Flight authority");
            org.pangrova.protocol.catalog.DatasetBlobFlightTask.require(task,approval);
            var seal=CanonicalTaskAdmissionSeals.create(task);
            verifyWorkerExecutionIdentity(task.getAttempt());verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof=scoped.verifyDatasetBlobFlight(seal,approval);
        } else if(protectedLance){
            if(!(authority instanceof TaskAdmissionAuthority.ProtectedLance scoped) || request.copySourceRead()!=null)
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing protected Lance authority");
            org.pangrova.protocol.catalog.ProtectedLanceTaskContract.require(task,approval);
            var seal=CanonicalTaskAdmissionSeals.create(task);
            verifyWorkerExecutionIdentity(task.getAttempt());verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof=scoped.verifyProtectedLance(seal,approval);
            if(proof==null || proof.protectedLance().isEmpty())throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"No original protected worker input");
        } else if (approval.startsWith(SubmitTaskRequest.REMOTE_SHUFFLE_PREFIX)) {
            if (!(authority instanceof TaskAdmissionAuthority.RemoteShuffle exchange)
                    || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Missing remote Shuffle authority");
            }
            var seal = org.pangrova.protocol.catalog.RemoteShuffleAdmission.require(task, approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = exchange.verifyRemoteShuffle(seal, approval);
            if (org.pangrova.protocol.catalog.RemoteShuffleAdmission.nativeInput(approval)) {
                verifyShufflePartition(task, approval, seal, exchange, proof);
            }
        } else if (approval.startsWith(SubmitTaskRequest.ICEBERG_CDC_PREFIX)) {
            if (!(authority instanceof TaskAdmissionAuthority.IcebergCdc events)
                    || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Missing Iceberg CDC authority");
            }
            var seal = org.pangrova.protocol.catalog.IcebergCdcAdmission.require(task, approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = events.verifyIcebergCdc(seal, approval);
        } else if (approval.startsWith(SubmitTaskRequest.REALTIME_EVENT_PREFIX)) {
            if (!(authority instanceof TaskAdmissionAuthority.RealtimeEvent events)
                    || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Missing realtime event authority");
            }
            var seal = org.pangrova.protocol.catalog.RealtimeEventAdmission.require(task, approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = events.verifyRealtimeEvent(seal, approval);
        } else if (approval.startsWith(SubmitTaskRequest.LANCE_ORDINARY_PREFIX)) {
            if (!(authority instanceof TaskAdmissionAuthority.LanceOrdinary files)
                    || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Missing ordinary Lance authority");
            }
            var seal = org.pangrova.protocol.catalog.LanceOrdinaryAdmission.require(task, approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = files.verifyLanceOrdinary(seal, approval);
        } else if (SubmitTaskRequest.isPaimonWrite(approval)) {
            if (!(authority instanceof TaskAdmissionAuthority.PaimonWrite writes)
                    || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Paimon writes require their own Meta task authority");
            }
            var seal = PaimonWriteTaskContract.require(task, approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = writes.verifyPaimonWrite(seal, approval);
        } else if (org.pangrova.protocol.catalog.MaterializationTaskContract.isApproval(approval)) {
            if (!(authority instanceof TaskAdmissionAuthority.Materialization writes)
                    || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Materialization writes require their own Meta task authority");
            }
            var seal = org.pangrova.protocol.catalog.MaterializationTaskContract.require(task, approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = writes.verifyMaterialization(seal, approval);
            if (approval.startsWith(org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.MARKER)) {
                verifyMaterializationEmptyOriginal(task,approval,seal,writes,proof);
            } else if(org.pangrova.protocol.catalog.MaterializationTaskContract.isNativeApproval(approval)){
                verifyMaterializationNativeOriginal(task,approval,seal,writes,proof);
            }
        } else if (approval.startsWith(SubmitTaskRequest.ICEBERG_WRITE_PREFIX)) {
            if (!(authority instanceof TaskAdmissionAuthority.IcebergWrite writes)
                    || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Iceberg writes require their own Meta task authority");
            }
            var seal = IcebergWriteTaskContract.require(task, approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = writes.verifyIcebergWrite(seal, approval);
        } else if (approval.startsWith(SubmitTaskRequest.EMBEDDING_PREFIX)) {
            if (!(authority instanceof TaskAdmissionAuthority.Embedding reads) || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Embedding calls require their own Meta task authority");
            }
            var seal = org.pangrova.protocol.catalog.EmbeddingTaskContract.require(task, approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = reads.verifyEmbedding(seal, approval);
        } else if (approval.startsWith(SubmitTaskRequest.QUALITY_READ_PREFIX)) {
            if (!(authority instanceof TaskAdmissionAuthority.Quality reads) || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Manual quality requires its own Meta task authority");
            }
            var seal = IcebergReadTaskContract.requireQuality(task, approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = reads.verifyQuality(seal, approval);
        } else if (SubmitTaskRequest.isPaimonRead(approval)) {
            if (!(authority instanceof TaskAdmissionAuthority.PaimonRead reads) || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Paimon reads require the independent Meta read authority");
            }
            var seal = approval.startsWith(org.pangrova.protocol.catalog.PaimonQualityTaskContract.MARKER)
                    ? org.pangrova.protocol.catalog.PaimonQualityTaskContract.require(task, approval)
                    : approval.startsWith(org.pangrova.protocol.catalog.PaimonLogicalReadTaskContract.MARKER)
                        ? org.pangrova.protocol.catalog.PaimonLogicalReadTaskContract.require(task,approval)
                        : PaimonReadTaskContract.require(task, approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = reads.verifyPaimonRead(seal, approval);
        } else if (approval.startsWith(SubmitTaskRequest.EXTERNAL_LANCE_READ_PREFIX)) {
            if (!(authority instanceof TaskAdmissionAuthority.ExternalLance reads)
                    || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "External Lance requires the independent registration authority");
            }
            var seal = org.pangrova.protocol.catalog.ExternalLanceReadQualification.requireApproval(task, approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = reads.verifyExternalLance(seal, approval);
        } else if (approval.startsWith(SubmitTaskRequest.MATERIALIZATION_READER_PREFIX)) {
            if (!(authority instanceof TaskAdmissionAuthority.MaterializationReader readers)
                    || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Materialization readers require their independent Meta authority");
            }
            var seal = org.pangrova.protocol.catalog.MaterializationReaderTaskContract.require(task, approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = readers.verifyMaterializationReader(seal, approval);
            verifyMaterializationOriginal(task, approval, seal, readers, proof);
        } else if (SubmitTaskRequest.isIcebergRead(approval)) {
            if (!(authority instanceof TaskAdmissionAuthority.Iceberg reads) || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Iceberg approvals require an independent Meta authority");
            }
            var seal = approval.startsWith(SubmitTaskRequest.NATIVE_TEXT_PREFIX)
                    ? org.pangrova.protocol.catalog.NativeTextTaskEvidence.require(task,approval)
                    : approval.startsWith(SubmitTaskRequest.NATIVE_ANN_PREFIX)
                    ? org.pangrova.protocol.catalog.NativeAnnTaskEvidence.require(task, approval)
                    : IcebergReadTaskContract.require(task, approval);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = reads.verifyIceberg(seal, approval);
        } else {
            if (!(authority instanceof TaskAdmissionAuthority.TableFree reads)
                    || request.copySourceRead() != null) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Table-free approval requires a dedicated Meta authority");
            }
            var seal = TableFreeReadTaskContract.require(task);
            verifyWorkerExecutionIdentity(task.getAttempt());
            verifyAdmissionDeadline(task.getDeadlineEpochMs());
            proof = reads.verifyTableFree(seal, approval);
        }
        if(proof!=null && proof.ordinaryScalar().isPresent()!=ordinaryScalar)
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Ordinary scalar proof mixed with another task");
        if(proof!=null && proof.protectedLance().isPresent()!=protectedLance)
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Protected Lance proof mixed with another task");
        if (proof != null && proof.materializationReader().isPresent()
                != approval.startsWith(SubmitTaskRequest.MATERIALIZATION_READER_PREFIX)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Materialization original membership is private to its selected reader");
        }
        if (proof != null && proof.shuffleIcebergNativeInput().isPresent()
                != org.pangrova.protocol.catalog.RemoteShuffleAdmission.nativeInput(approval)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Changed native Shuffle source purpose");
        }
        if(proof!=null&&proof.materializationNativeInput().isPresent()
                !=org.pangrova.protocol.catalog.MaterializationTaskContract.isNativeApproval(approval)){
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Changed original Native source purpose");
        }
        if (proof!=null && proof.materializationEmptyDeclaration().isPresent()
                != approval.startsWith(org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.MARKER)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Unexpected original empty materialization evidence");
        }
        if (proof != null && proof.writeHead().isPresent()
                != (approval.startsWith(SubmitTaskRequest.ICEBERG_WRITE_PREFIX)
                    || approval.startsWith(SubmitTaskRequest.ICEBERG_CDC_PREFIX)
                    || org.pangrova.protocol.catalog.MaterializationTaskContract.isApproval(approval))) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Worker metadata evidence differs from the selected task purpose");
        }
        bindVerifiedTaskAdmission(task.getAttempt().getControlEpoch(), proof);
        return new NetworkAdmission(request, proof);
    }

    private void verifyShufflePartition(TaskRequest task, com.google.protobuf.ByteString approval,
            org.pangrova.protocol.v2.TaskAdmissionSealRequest seal, TaskAdmissionAuthority.RemoteShuffle exchange,
            TaskAdmissionProof proof) {
        if (proof == null || proof.shuffleIcebergNativeInput().isEmpty()) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED, "Missing native Shuffle proof");
        }
        proof.requireFresh();
        // Meta has verified the complete signed input set, including the membership of every upstream source.
        // Empty producers and exchange-only consumers have no local source files to reopen through the SDK.
        if (task.getSplitsCount() == 0) return;
        if (!(materializationReadVerifier instanceof org.pangrova.worker.task.admission.ShuffleNativeReadVerifier verifier)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED, "Missing native proof reader");
        }
        var evidence = proof.shuffleIcebergNativeInput().orElseThrow();
        Runnable current = () -> {
            proof.requireFresh();
            verifyWorkerExecutionIdentity(task.getAttempt());
            var live = exchange.verifyRemoteShuffle(seal, approval);
            live.requireFresh();
            if (live.originalControlEpoch() != proof.originalControlEpoch()
                    || live.shuffleIcebergNativeInput().filter(evidence::equals).isEmpty()) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED, "Native Shuffle input changed");
            }
        };
        try {
            verifier.verifyShufflePartition(task, evidence, current);
            current.run();
        } catch (java.io.IOException failure) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED, "Unverified Shuffle input", failure);
        }
    }

    private static void requireUnsignedAllowed(TaskRequest task) {
        if (org.pangrova.protocol.catalog.GenerationTaskContract.candidate(task)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED, "No unsigned generation page");
        }
        if(org.pangrova.protocol.catalog.ProtectedLanceTaskContract.candidate(task) || org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.candidate(task))
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"No unsigned protected Lance task");
        if (org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(task)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Remote Shuffle needs an original, signed partition approval");
        }
        if (org.pangrova.protocol.catalog.LanceOrdinaryAdmission.isOrdinary(task)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Ordinary Lance files require the original signed Meta approval");
        }
        if (org.pangrova.protocol.catalog.MaterializationReaderTaskContract.isCandidate(task)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Private materialization reads require their original signed Meta approval");
        }
        if (PaimonReadTaskContract.isCandidate(task)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Paimon managed reads require the original signed Meta approval");
        }
        if (PaimonWriteTaskContract.isPaimonWrite(task)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Paimon INSERT requires the original signed Meta write approval");
        }
    }

    /** A verified proof cannot be reused on another manager, task or detached approval. */
    public final class NetworkAdmission {
        private final SubmitTaskRequest original;
        private final TaskAdmissionProof proof;

        private NetworkAdmission(SubmitTaskRequest original, TaskAdmissionProof proof) {
            this.original = original;
            this.proof = proof;
        }

        /** Recheck proof freshness after result-ticket preparation and before reserving resources. */
        public TaskAdmission submit(ValidatedTaskSubmission request, TaskBodyAdmission body) {
            if (original != request.submission()) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Meta admission does not match the verified network submission");
            }
            bindVerifiedTaskAdmission(original.taskRequest().getAttempt().getControlEpoch(), proof);
            return submissionHandler.submitValidatedTask(request, body, proof);
        }
    }

    void scheduleTaskSetup(TaskBodyAdmission body, Runnable setup) {
        if (body.capacity != taskSubmissionBytes || body.ingressClosed || body.bytes == 0) {
            throw new IllegalStateException("Worker task setup requires its original task body admission");
        }
        // From this point either a scheduled setup or its rejection releases the allowance.
        body.ingressClosed = true;
        boolean scheduled = false;
        try {
            taskSetupExecutor.execute(() -> {
                try {
                    ExecutorDrain.runOwned(taskSetupExecutor, setup);
                } finally {
                    body.release();
                }
            });
            scheduled = true;
        } catch (java.util.concurrent.RejectedExecutionException rejected) {
            throw new org.pangrova.worker.exception.TaskAdmissionException(
                    org.pangrova.worker.enums.TaskAdmissionReason.CAPACITY,
                    "Worker task setup is closed or at capacity");
        } finally {
            if (!scheduled) body.release();
        }
    }

    /**
     * Enables fail-closed Coordinator epoch validation for all subsequent task
     * admissions. Production Worker bootstrap calls this before exposing the
     * task HTTP endpoint whenever a Coordinator URL is configured.
     */
    public void requireControlEpochHandshake() {
        admissionFences.requireHandshake();
    }

    /**
     * Observes an epoch received over the authenticated registration/heartbeat
     * control channel. Epochs advance monotonically and can never be rolled back.
     */
    public void observeControlEpoch(long epoch) {
        admissionFences.observeEpoch(epoch);
    }

    /** Deployment readiness check only; every task still requires its exact issued epoch and owner. */
    public void requireControlPlaneRegistration() {
        if (!admissionFences.hasObservedControlEpoch()) {
            throw new IllegalStateException("Worker has not completed its Coordinator registration handshake");
        }
    }

    /** Rejects admission when the request does not carry the active control epoch. */
    public void verifyControlEpochForAdmission(Long epoch) {
        admissionFences.verifyEpoch(epoch);
    }

    /**
     * Enables Meta task-selection proof and keeps the local control-epoch fence armed. Only the
     * exact original control epoch returned by the verified selection can satisfy the fence.
     */
    public synchronized void configureMetaTaskAdmission(TaskAdmissionAuthority authority) {
        checkNotNull(authority, "authority");
        if (metaTaskAdmissionAuthority != null) {
            throw new IllegalStateException("Meta task admission authority already configured");
        }
        if (statusCollector != null && authority instanceof OriginalSourceTerminal original) {
            statusCollector.installOriginalSourceTerminal(original);
        }
        metaTaskAdmissionAuthority = authority;
        admissionFences.requireHandshake();
    }

    /** Called only after this process's Native SDK returned a canonical GENESIS producer/observer result. */
    public void recordNativeStageResult(org.pangrova.protocol.v2.LanceBlobStageControlRequest stage, String invocation,
            int action, Integer ordinal, com.google.protobuf.ByteString bytes) {
        var authority = metaTaskAdmissionAuthority;
        if (authority == null) return; // Independent non-Meta qualification tool has no Meta mutation.
        if (!(authority instanceof OriginalSourceTerminal original)) throw new IllegalStateException("Original stage result authority unavailable");
        original.nativeStageResult(stage, invocation, action, ordinal, bytes);
    }

    /** Reports whether this Worker admits tasks through the Meta selection proof. */
    public boolean metaTaskAdmissionConfigured() {
        return metaTaskAdmissionAuthority != null;
    }

    /** Verifies the exact original network task through Meta and binds its committed control epoch. */
    public TaskAdmissionProof verifyTaskAdmission(TaskRequest request) {
        var authority = metaTaskAdmissionAuthority;
        if (authority == null) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.UNAVAILABLE,
                    "Meta task admission authority is not configured");
        }
        requireUnsignedAllowed(request);
        var seal = CanonicalTaskAdmissionSeals.create(request);
        return verifyMetaSeal(authority, seal);
    }

    /** Binds an exact Meta selection proof before any admission side effect or owner change. */
    public void bindVerifiedTaskAdmission(long expectedControlEpoch, TaskAdmissionProof proof) {
        if (metaTaskAdmissionAuthority == null) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.UNAVAILABLE,
                    "Meta task admission authority is not configured");
        }
        if (proof == null) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.UNAVAILABLE,
                    "Meta task selection proof is absent");
        }
        if (proof.originalControlEpoch() != expectedControlEpoch) {
            throw new ControlEpochFenceException(ControlEpochFenceReason.EPOCH_MISMATCH,
                    "Meta task selection returned a foreign original control epoch "
                            + proof.originalControlEpoch() + " for task epoch "
                            + expectedControlEpoch);
        }
        proof.requireFresh();
        admissionFences.observeEpoch(expectedControlEpoch);
        admissionFences.verifyEpoch(expectedControlEpoch);
    }

    /** Verifies an exact original seal through Meta or the legacy control-epoch fence. */
    public void verifySealAdmission(TaskAdmissionSealRequest seal) {
        var authority = metaTaskAdmissionAuthority;
        if (authority == null) {
            verifyControlEpochForAdmission(seal.getAttempt().getControlEpoch());
            return;
        }
        verifyMetaSeal(authority, seal);
    }

    private TaskAdmissionProof verifyMetaSeal(
            TaskAdmissionAuthority authority, TaskAdmissionSealRequest seal) {
        CanonicalTaskAdmissionSeals.validate(seal, seal.getAttempt().getTaskId());
        var proof = authority.verify(seal);
        bindVerifiedTaskAdmission(seal.getAttempt().getControlEpoch(), proof);
        return proof;
    }

    void requireCompactionSeal(TaskAdmissionSealRequest seal) {
        if (!(metaTaskAdmissionAuthority instanceof TaskAdmissionAuthority.CompactionExit exit)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "No compaction exit authority");
        }
        exit.requireCompactionSeal(seal);
    }

    void verifyExistingCleanupControlEpoch(long epoch) {
        admissionFences.verifyExistingCleanup(epoch);
    }

    /** Reports whether this process can execute bounded CDC ingestion in its JVM. */
    public boolean cdcIngestSupported() {
        return taskExecutor instanceof org.pangrova.worker.execution.CompositeTaskExecutor composite
                && composite.supportsWorkerTask(org.pangrova.protocol.v2.TaskKind.TASK_KIND_CDC_INGEST);
    }

    /** Only an installed backend with positive request-level compaction qualification may admit this task. */
    public boolean compactionStageSupported(org.pangrova.protocol.v2.TaskRequest request) {
        return taskExecutor instanceof org.pangrova.worker.execution.CompositeTaskExecutor composite
                && composite.supportsWorkerTask(request);
    }

    /**
     * Read-only qualification for the exact proposed stage before durable Coordinator enrollment.
     * This does not reserve an execution, restore ownership, open a connector, or authorize a
     * later admission. The actual task submission independently rechecks all authority.
     */
    public boolean qualifiesCompactionStage(org.pangrova.protocol.v2.TaskRequest request) {
        if (request.getTaskKind() != org.pangrova.protocol.v2.TaskKind.TASK_KIND_COMPACT_STAGE
                || !taskAdmissions.acceptingAdmissions()
                || request.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            return false;
        }
        try {
            org.pangrova.protocol.catalog.CanonicalTaskRequests.validateForAdmission(request);
            verifyWorkerExecutionIdentity(request.getAttempt());
            var authority = metaTaskAdmissionAuthority;
            long epoch = request.getAttempt().getControlEpoch();
            if (epoch <= 0) return false;
            // Placement precedes the first durable issuance. An enrolled, Ready Worker may report
            // capabilities before its first selection, but only a verified selection can arm the fence.
            if (authority instanceof TaskAdmissionAuthority.Placement placement) {
                if (!placement.admissionOpen()) return false;
                if (admissionFences.hasObservedControlEpoch()) verifyControlEpochForAdmission(epoch);
                if (!compactionStageSupported(request)) return false;
                if (admissionFences.hasObservedControlEpoch()) verifyControlEpochForAdmission(epoch);
                return placement.admissionOpen() && taskAdmissions.acceptingAdmissions()
                        && request.getDeadlineEpochMs() > System.currentTimeMillis();
            }
            verifyControlEpochForAdmission(epoch);
            return compactionStageSupported(request);
        } catch (RuntimeException unavailable) {
            return false;
        }
    }

    /** Rejects task admission when its exact query or job owner does not match. */
    public void verifyExecutionOwnerForAdmission(SubmitTaskRequest request) {
        var attempt = request.taskRequest().getAttempt();
        admissionFences.verifyExecution(attempt.getQueryOrJobId(), attempt.getExecutionOwner());
    }

    /** Recheck the original task and fences for each provider window of a retained FILE write. */
    @org.pangrova.common.api.annotation.Internal
    public void requireCurrentRetainedFileCopy(org.pangrova.protocol.v2.TaskAdmissionSealRequest seal) {
        var attempt = seal.getAttempt();
        if (drainExecutor.isDraining()) throw new IllegalStateException("Worker admission is draining");
        verifyWorkerExecutionIdentity(attempt);
        verifyControlEpochForAdmission(attempt.getControlEpoch());
        // In Meta mode the active entry can only exist after its original Meta selection proof.
        verifyAdmissionDeadline(seal.getDeadlineEpochMs());
        verifyExecutionOwnerForControl(attempt.getQueryOrJobId(), attempt.getExecutionOwner());
        taskAdmissions.requireActiveRetainedFileCopy(seal);
    }

    /** Reserves the exact durable FILE query attempt before it can acquire any provider resource. */
    @org.pangrova.common.api.annotation.Internal
    public RetainedStageFileTaskAdmission admitRetainedStageFileRead(
            org.pangrova.protocol.stage.RetainedStageFileAdmission original) {
        var seal = original.seal();
        var attempt = seal.getAttempt();
        if (drainExecutor.isDraining()) throw new IllegalStateException("Worker admission is draining");
        verifyWorkerExecutionIdentity(attempt);
        verifySealAdmission(seal);
        verifyAdmissionDeadline(seal.getDeadlineEpochMs());
        verifyExecutionOwnerForControl(attempt.getQueryOrJobId(), attempt.getExecutionOwner());
        var reservation = taskAdmissions.reserveRetainedStageFileRead(seal);
        if (!reservation.first()) {
            throw new TaskAdmissionException(TaskAdmissionReason.IDENTITY_CONFLICT,
                    "Original retained Stage FILE read is already owned");
        }
        try {
            reservation.admitted();
        } catch (RuntimeException | Error beforeOwnership) {
            reservation.rejectedBeforeOwnership(beforeOwnership);
            throw beforeOwnership;
        }
        return new RetainedStageFileTaskAdmission(this, seal, reservation);
    }

    /** Admits only a private planner whose exact journal issuance was already independently established. */
    @org.pangrova.common.api.annotation.Internal
    public LanceMaintenanceAdmission admitRecordedLancePlanning(
            org.pangrova.protocol.v2.TaskAdmissionSealRequest authority) {
        return admitLanceMaintenance(authority, TaskAdmissionOwnerKind.RECORDED_LANCE_PLANNING);
    }

    /** Registers the independently resolved durable Lance finalization owner before any local Native access. */
    @org.pangrova.common.api.annotation.Internal
    public LanceMaintenanceAdmission admitRecordedLanceFinalization(
            org.pangrova.protocol.v2.TaskAdmissionSealRequest authority) {
        return admitLanceMaintenance(authority, TaskAdmissionOwnerKind.RECORDED_LANCE_FINALIZATION);
    }

    private LanceMaintenanceAdmission admitLanceMaintenance(
            org.pangrova.protocol.v2.TaskAdmissionSealRequest authority, TaskAdmissionOwnerKind kind) {
        org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.validate(
                authority, authority.getAttempt().getTaskId());
        var attempt = authority.getAttempt();
        verifyWorkerExecutionIdentity(attempt);
        verifySealAdmission(authority);
        verifyAdmissionDeadline(authority.getDeadlineEpochMs());
        verifyExecutionOwnerForControl(attempt.getQueryOrJobId(), attempt.getExecutionOwner());
        var reservation = taskAdmissions.reserveLanceMaintenance(authority, kind);
        if (!reservation.first()) {
            throw new TaskAdmissionException(TaskAdmissionReason.IDENTITY_CONFLICT,
                    "Original recorded Lance maintenance is already owned");
        }
        try {
            reservation.admitted();
        } catch (RuntimeException | Error failure) {
            reservation.rejectedBeforeOwnership(failure);
            throw failure;
        }
        return new LanceMaintenanceAdmission(this, authority, reservation, kind);
    }

    /** Applies the same execution-owner fence to metadata publication commands. */
    public void verifyExecutionOwnerForControl(
            String executionId, org.pangrova.protocol.v2.ExecutionOwnerIdentity identity) {
        admissionFences.verifyExecution(executionId, identity);
    }

    public TaskCancelResult cancelTask(String taskId) {
        return cancellation.cancelTask(taskId);
    }

    void cancelForAdmissionSeal(String taskId) {
        cancellation.cancelTask(taskId, true);
    }

    /** Seals an exact canonical admission; empty means real resource exit remains unproven. */
    public Optional<org.pangrova.protocol.v2.TaskReport> sealAdmission(
            org.pangrova.protocol.v2.TaskAdmissionSealRequest request) {
        return admissionControl.seal(request);
    }

    /** Checks the physical admission deadline before ticket creation or any resource acquisition. */
    public void verifyAdmissionDeadline(long deadlineEpochMs) {
        taskAdmissions.requireUnexpired(deadlineEpochMs);
    }

    public void releaseTaskExecutor(String taskId) {
        cancellation.releaseTaskExecutor(taskId);
    }

    /**
     * Initializes the task manager. Called during Worker Phase 2 startup.
     */
    public void initialize() {
        if (deps != null && deps.transportDeps() != null && !deps.transportDeps().isFullyWired()) {
            LOG.warn("event=transports_not_fully_wired message=TransportRefs are not fully wired; "
                    + "exchange operations may silently no-op in production");
        }
        LOG.info("event=task_manager_initialized");
    }

    /**
     * Sets a callback invoked with queryId when a task completes successfully.
     * Used by WorkerBootstrap to wire result expiration scheduling.
     */
    public void setCompletionCallback(Consumer<String> callback) {
        this.completionCallback = callback;
    }

    /** Enables state-machine-only reporting; this mode supplies no Native execution evidence. */
    public void setAutoFinishReporter(TaskStatusReporter reporter) {
        this.autoFinishReporter = reporter;
    }

    /**
     * F-CHAIN-CACHE-02: Wires the producer side of cache-locality scheduling.
     * Once set, every task submission records its split file paths into the
     * tracker, which the worker heartbeat samples and reports to the
     * coordinator. Set during worker bootstrap; null in tests that do not
     * exercise the heartbeat path.
     */
    /** Re-select and independently verify the original MRD again at the actual Native dispatch boundary. */
    /** Repeat the actual original source proof at the Native boundary as well as admission. */
    public void requireOriginalMaterializationEmpty(SubmitTaskRequest request) {
        var task=request.taskRequest();
        var approval=request.taskApproval();
        if (!(metaTaskAdmissionAuthority instanceof TaskAdmissionAuthority.Materialization writes)
                || !approval.startsWith(org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.MARKER)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing original empty authority");
        }
        var seal=org.pangrova.protocol.catalog.MaterializationTaskContract.require(task,approval);
        verifyWorkerExecutionIdentity(task.getAttempt());
        verifyAdmissionDeadline(task.getDeadlineEpochMs());
        var proof=writes.verifyMaterialization(seal,approval);
        verifyMaterializationEmptyOriginal(task,approval,seal,writes,proof);
    }

    private void verifyMaterializationEmptyOriginal(TaskRequest task,com.google.protobuf.ByteString approval,
            org.pangrova.protocol.v2.TaskAdmissionSealRequest seal,
            TaskAdmissionAuthority.Materialization writes,TaskAdmissionProof proof) {
        var verifier=materializationEmptyVerifier;
        if (verifier==null || proof==null || proof.materializationEmptyDeclaration().isEmpty()) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"No original empty materialization verifier");
        }
        var evidence=proof.materializationEmptyDeclaration().orElseThrow();
        Runnable guard=()-> {
            proof.requireFresh();
            verifyWorkerExecutionIdentity(task.getAttempt());
            var live=writes.verifyMaterialization(seal,approval);
            live.requireFresh();
            if (!live.materializationEmptyDeclaration().filter(evidence::equals).isPresent()
                    || live.originalControlEpoch()!=proof.originalControlEpoch()
                    || !live.writeHead().equals(proof.writeHead())) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Empty source or output authority changed");
            }
        };
        try{
            guard.run();
            verifier.verify(task,approval,evidence,guard);
            guard.run();
        }catch(java.io.IOException failure){
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Cannot verify original empty Iceberg provider data",failure);
        }
    }

    private void requireOriginalMaterializationNative(SubmitTaskRequest request){
        var task=request.taskRequest();var approval=request.taskApproval();
        if(!(metaTaskAdmissionAuthority instanceof TaskAdmissionAuthority.Materialization writes)){
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing original Native input authority");
        }
        var seal=org.pangrova.protocol.catalog.MaterializationTaskContract.require(task,approval);
        verifyWorkerExecutionIdentity(task.getAttempt());verifyAdmissionDeadline(task.getDeadlineEpochMs());
        var proof=writes.verifyMaterialization(seal,approval);
        verifyMaterializationNativeOriginal(task,approval,seal,writes,proof);
    }

    private void verifyMaterializationNativeOriginal(TaskRequest task,com.google.protobuf.ByteString approval,
            org.pangrova.protocol.v2.TaskAdmissionSealRequest seal,TaskAdmissionAuthority.Materialization writes,
            TaskAdmissionProof proof){
        var verifier=materializationReadVerifier;
        if(verifier==null||proof==null||proof.materializationNativeInput().isEmpty()){
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing independent Native proof reader");
        }
        var evidence=proof.materializationNativeInput().orElseThrow();
        Runnable guard=()->{
            proof.requireFresh();verifyWorkerExecutionIdentity(task.getAttempt());
            var live=writes.verifyMaterialization(seal,approval);live.requireFresh();
            if(!live.materializationNativeInput().filter(evidence::equals).isPresent()
                    ||!live.writeHead().equals(proof.writeHead())||live.originalControlEpoch()!=proof.originalControlEpoch()){
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Native source or sink proof changed");
            }
        };
        try{
            guard.run();verifier.verifyNativeInput(task,approval,evidence,guard);guard.run();
        }catch(java.io.IOException failure){
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Cannot prove original Native input member",failure);
        }
    }

    /** Re-select the real source at JNI handoff; an earlier network admission is not a physical permit. */
    public org.pangrova.worker.task.admission.LanceQualityOriginal requireOriginalLanceQuality(SubmitTaskRequest request){
        if(!(metaTaskAdmissionAuthority instanceof TaskAdmissionAuthority.LanceQuality selected))
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing original Lance quality source authority");
        var task=request.taskRequest();org.pangrova.protocol.catalog.LanceQualityTaskContract.require(task,request.taskApproval());
        verifyWorkerExecutionIdentity(task.getAttempt());verifyAdmissionDeadline(task.getDeadlineEpochMs());
        var original=selected.originalLanceQuality(request);original.requireCurrent().run();return original;
    }

    public org.pangrova.worker.task.admission.OrdinaryLanceOriginal requireOriginalOrdinaryLance(SubmitTaskRequest request){
        if(!(metaTaskAdmissionAuthority instanceof TaskAdmissionAuthority.OrdinaryLance selected))
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing protected Lance source authority");
        var task=request.taskRequest();org.pangrova.protocol.catalog.OrdinaryLanceScalarTaskContract.require(task,request.taskApproval());
        verifyWorkerExecutionIdentity(task.getAttempt());verifyAdmissionDeadline(task.getDeadlineEpochMs());
        var original=selected.originalOrdinaryLance(request);original.requireCurrent().run();return original;
    }

    public org.pangrova.worker.task.admission.ProtectedLanceOriginal requireOriginalProtectedLance(SubmitTaskRequest request){
        if(!(metaTaskAdmissionAuthority instanceof TaskAdmissionAuthority.ProtectedLance selected))
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,"Missing protected Lance source authority");
        var task=request.taskRequest();org.pangrova.protocol.catalog.ProtectedLanceTaskContract.require(task,request.taskApproval());
        verifyWorkerExecutionIdentity(task.getAttempt());verifyAdmissionDeadline(task.getDeadlineEpochMs());
        var original=selected.originalProtectedLance(request);original.requireCurrent().run();return original;
    }

    public void requireOriginalMaterializationRead(SubmitTaskRequest request) {
        if(org.pangrova.protocol.catalog.MaterializationTaskContract.isNativeApproval(request.taskApproval())){
            requireOriginalMaterializationNative(request);return;
        }

        var task = request.taskRequest();
        var approval = request.taskApproval();
        if (!(metaTaskAdmissionAuthority instanceof TaskAdmissionAuthority.MaterializationReader readers)) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Missing original materialization read authority");
        }
        var seal = org.pangrova.protocol.catalog.MaterializationReaderTaskContract.require(task, approval);
        verifyWorkerExecutionIdentity(task.getAttempt());
        verifyAdmissionDeadline(task.getDeadlineEpochMs());
        var proof = readers.verifyMaterializationReader(seal, approval);
        verifyMaterializationOriginal(task, approval, seal, readers, proof);
    }

    private void verifyMaterializationOriginal(TaskRequest task, com.google.protobuf.ByteString approval,
            org.pangrova.protocol.v2.TaskAdmissionSealRequest seal,
            TaskAdmissionAuthority.MaterializationReader readers, TaskAdmissionProof proof) {
        var verifier = materializationReadVerifier;
        if (verifier == null || proof == null || proof.materializationReader().isEmpty()) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Original provider materialization reader is not qualified");
        }
        var evidence = proof.materializationReader().orElseThrow();
        Runnable current = () -> {
            proof.requireFresh();
            verifyWorkerExecutionIdentity(task.getAttempt());
            var live = readers.verifyMaterializationReader(seal, approval);
            live.requireFresh();
            if (!live.materializationReader().filter(evidence::equals).isPresent()
                    || live.originalControlEpoch() != proof.originalControlEpoch()) {
                throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                        "Original materialization membership changed during provider verification");
            }
        };
        try {
            current.run();
            verifier.verify(task, approval, evidence, current);
            current.run();
        } catch (java.io.IOException failure) {
            throw new TaskAdmissionAuthorityException(TaskAdmissionAuthorityReason.DENIED,
                    "Cannot verify the original materialization provider membership", failure);
        }
    }

    public void setRecentFileAccessTracker(org.pangrova.worker.cache.RecentFileAccessTracker tracker) {
        this.recentFileAccessTracker = tracker;
    }

    /**
     * Permanently rejects new admission/publication after this process loses membership.
     * Does not block the heartbeat callback or claim existing executions have drained.
     * Existing task cleanup, status and output release remain available.
     */
    public void fenceAdmission() {
        taskAdmissions.closeAdmissions();
        drainExecutor.beginDraining();
    }

    /** Drains running tasks and waits for completion during Worker shutdown. */
    public void drainAndWait() {
        drainExecutor.drainAndWait();
    }

    /**
     * Drains running tasks and waits for completion with a configurable timeout.
     */
    public void drainAndWait(int timeoutSeconds) {
        drainExecutor.drainAndWait(timeoutSeconds);
    }

    /**
     * Returns the current state of a task.
     */
    public Optional<TaskState> getTaskState(String taskId) {
        return Optional.ofNullable(tasks.get(taskId)).map(TaskInfo::getState);
    }

    /**
     * Returns the observable state of a registered task.
     * External code should use this instead of accessing TaskStateMapper directly.
     */
    public Optional<ReportedTaskState> getReportedTaskState(String taskId) {
        return getTaskState(taskId).map(TaskStateMapper::toReportedState);
    }

    /** Resolves a Native handle only for the exact admitted running attempt. */
    public OptionalLong getRuntimeFilterHandle(org.pangrova.protocol.v2.TaskAttemptId attempt) {
        String local = taskAdmissions.resolveRuntimeFilterAttempt(attempt);
        TaskInfo info = local == null ? null : tasks.get(local);
        if (info == null || info.getState() != TaskState.RUNNING) {
            return OptionalLong.empty();
        }
        long handle = info.executorHandle();
        return handle == 0L ? OptionalLong.empty() : OptionalLong.of(handle);
    }

    /** Snapshot of completed Native scalar-index decisions in retained task records. */
    public IndexSplitTotals getNativeIndexSplitTotals() {
        long evaluated = 0;
        long skipped = 0;
        for (TaskInfo info : tasks.values()) {
            var stats = info.terminalTaskStats();
            if (stats == null || stats.getSerializedSize() == 0) {
                continue;
            }
            evaluated = Math.addExact(evaluated, stats.getIndexSplitsEvaluated());
            skipped = Math.addExact(skipped, stats.getIndexSplitsSkipped());
        }
        return new IndexSplitTotals(evaluated, skipped);
    }

    public record IndexSplitTotals(long evaluated, long skipped) {}

    /**
     * Returns the per-task shuffle server port, or 0 if no shuffle server was started.
     */
    public int getShufflePort(String taskId) {
        TaskInfo info = tasks.get(taskId);
        return info != null ? info.shufflePort() : 0;
    }

    public Optional<org.pangrova.shuffle.api.ShuffleServerHandle> getShuffleServerHandle(
            String taskId) {
        TaskInfo info = tasks.get(taskId);
        return Optional.ofNullable(info == null ? null : info.shuffleServerHandle());
    }

    /**
     * Returns the shared {@link TaskExecutor} used by this TaskManager.
     * The exchange client must use the SAME executor instance that the task
     * is running on — creating a new executor would route exchange data
     * to a different native context (BUG-W03).
     *
     * @return the shared TaskExecutor, or empty if TaskManager is in
     *         state-machine-only mode (no execution pipeline)
     */
    public Optional<org.pangrova.worker.execution.TaskExecutor> getSharedNativeExecutor() {
        return Optional.ofNullable(taskExecutor);
    }

    /** Counts admitted attempts that still own preparation, execution or cleanup. */
    public int getInFlightTaskCount() {
        return taskAdmissions.inFlightTaskCount();
    }

    /**
     * Returns the count of tasks currently in RUNNING state.
     */
    public int getRunningTaskCount() {
        return (int) tasks.values().stream()
                .filter(info -> info.getState() == TaskState.RUNNING)
                .count();
    }

    /**
     * Cancels all non-terminal tasks and removes terminal ones from tracking.
     */
    public int cancelAllRunningTasks() {
        return drainExecutor.cancelAllRunningTasks();
    }

    /**
     * Releases native executors for tasks that have reached a terminal state.
     */
    public int releaseTerminalTaskExecutors() {
        return drainExecutor.releaseTerminalTaskExecutors();
    }

    /**
     * Removes tasks in terminal state older than the specified retention.
     */
    public int cleanupTerminalTasks(java.time.Duration retention) {
        return TaskCleanupScheduler.cleanupTerminalTasks(
                tasks, retention, info -> {
                    drainExecutor.releaseTerminalTask(info);
                    removeCoordinatorIndex(info);
                });
    }

    /**
     * Starts periodic cleanup of terminal tasks.
     */
    public void startPeriodicCleanup(java.util.concurrent.ScheduledExecutorService executor,
                                     java.time.Duration retention,
                                     java.time.Duration interval) {
        drainExecutor.startPeriodicCleanup(executor, retention, interval,
                this::removeCoordinatorIndex);
    }

    /** Run a non-blocking local drain on the Worker cleanup timer until its original owner cancels it. */
    public Runnable scheduleControlCleanup(long deadlineEpochMs, Runnable cleanup) {
        return drainExecutor.scheduleControlCleanup(deadlineEpochMs, cleanup);
    }

    void removeCoordinatorIndex(TaskInfo info) {
        admissionControl.completed(info);
    }

    private void notifyCompletion(String queryId) {
        Consumer<String> cb = completionCallback;
        if (cb != null) {
            cb.accept(queryId);
        }
    }

    private TaskLifecycleManager.LifecycleCallback buildLifecycleCallback() {
        return new TaskLifecycleManager.LifecycleCallback() {
            @Override
            public boolean transition(String taskId, TaskState target) {
                return TaskManager.this.transition(taskId, target);
            }

            @Override
            public void clearCoordinatorIndex(TaskInfo info) {
                removeCoordinatorIndex(info);
            }

            @Override
            public void watchFinishedResult(TaskInfo info) {
                drainExecutor.watchFinishedResult(info, taskExecutor, TaskManager.this::removeCoordinatorIndex);
            }

            @Override
            public void notifyCompletion(String queryId) {
                TaskManager.this.notifyCompletion(queryId);
            }
        };
    }

    /**
     * Transitions a task to the target state with validation.
     */
    boolean transition(String taskId, TaskState target) {
        TaskInfo info = tasks.get(taskId);
        if (info == null) {
            return false;
        }
        // CAS loop: atomically check current state is allowed and update.
        // Prevents race conditions where concurrent transitions (e.g. cancel + fail)
        // could bypass validation.
        while (true) {
            TaskState current = info.getState();
            if (!TaskStateTransitions.isAllowed(current, target)) {
                LOG.warn("event=invalid_task_transition taskId={} from={} to={}", taskId, current, target);
                return false;
            }
            if (info.compareAndSetState(current, target)) {
                LOG.debug("event=task_transition taskId={} from={} to={}", taskId, current, target);
                if (TaskStateTransitions.isTerminal(target)) {
                    onTerminalTransition(info, taskId, target);
                }
                return true;
            }
            // CAS failed — another thread changed state; retry with fresh read.
        }
    }

    private void onTerminalTransition(TaskInfo info, String taskId, TaskState terminal) {
        QueryCancellationPropagator prop = cancellationPropagator;
        if (prop != null) {
            prop.deregisterTask(info.queryId(), taskId);
        }
        if (tasks.releaseLiveTask(info)) {
            admissionFences.retireExecution(info.queryId());
        }
        lifecycleMetrics.observeTerminal(info, terminal);
        drainExecutor.signalTerminalTransition();
    }
}
