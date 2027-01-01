package org.pangrova.coordinator.generation;

import org.pangrova.protocol.catalog.IcebergOssGeneratedSourceQualification;

import org.pangrova.coordinator.scheduler.placement.TaskMemoryGrant;
import org.pangrova.coordinator.enums.ScheduledTaskState;
import org.pangrova.coordinator.generation.runtime.GenerationDispatchFailure;
import org.pangrova.coordinator.scheduler.placement.NativeIndexWorkerPlacement;
import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;

import org.pangrova.execution.task.DispatchResult;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.scheduler.placement.WorkerCapabilityMatcher;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.generation.api.execution.GenerationMultipartControl;
import org.pangrova.generation.api.enums.GenerationJobState;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableStageRuntime.PreparedTask;
import org.pangrova.persistence.generation.api.execution.GenerationMultipartJournal;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.generation.api.job.GenerationPageControl;
import org.pangrova.persistence.generation.api.job.GenerationPublicationRecovery;
import org.pangrova.persistence.generation.api.execution.GenerationPartitionPreparation;
import org.pangrova.coordinator.generation.runtime.DurableGenerationGraphs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;

import static org.pangrova.common.validation.Preconditions.requirePositiveDuration;

/**
 * Query-role control-plane poller for replayable Native artifact work.
 *
 * <p>It moves only immutable plans, bindings, split descriptors, leases and
 * Worker identities. Source rows and artifact bytes flow directly between the
 * Native Worker and object storage.</p>
 */
public final class DurableGenerationDispatcher implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(
            DurableGenerationDispatcher.class);
    private static final Duration SHUTDOWN_DRAIN_TIMEOUT = Duration.ofSeconds(5);
    private static final long DRAIN_CHECK_INTERVAL_MILLIS = 10;
    private static final Duration SHUTDOWN_SEAL_RPC_LIMIT = Duration.ofSeconds(1);
    private final GenerationPollLifecycle pollLifecycle = new GenerationPollLifecycle();

    private final GenerationPageControl store;
    private final GenerationMultipartJournal multipartJournal;
    private final Consumer<org.pangrova.generation.api.job.GenerationJob> snapshotValidator;
    private final TaskScheduler scheduler;
    private final WorkerManager workerManager;
    private final TaskDispatcher taskDispatcher;
    private final CoordinatorTaskTracker taskTracker;
    private final String coordinatorId;
    private final LongSupplier epochSupplier;
    private final GenerationExecutionOwnership executionOwnership;
    private final ConcurrentHashMap<org.pangrova.generation.api.identity.GenerationJobKey,
            org.pangrova.execution.api.ownership.ExecutionAnchor> ownedJobs = new ConcurrentHashMap<>();
    private final Duration leaseDuration;
    private final Duration retryBackoff;
    private final int maxInFlight;
    private final Clock clock;
    private final GenerationDispatchRequestFactory requestFactory;
    private final org.pangrova.coordinator.query.execution.dispatch.dag.control
            .DurableSourceReadPreparation sourceReads;
    private final Optional<DurableGenerationGraphs> graphs;
    private final org.pangrova.coordinator.query.execution.dispatch.dag.runtime.StagePartitionDispatcher partitions;
    private final ConcurrentHashMap<String, ActiveAttempt> active =
            new ConcurrentHashMap<>();

    /** Trusted bootstrap installs the Native index Worker set; generic worker registration never enables it. */
    public void installNativeIndexWorkers(
            String tenant, java.util.Set<NativeIndexWorkerPlacement.Enrollment> enrolled) {
        sourceReads.installNativeIndexWorkers(tenant, enrolled);
    }

    /** Independently signed output uses the same original candidate and lease path as all durable work. */
    public void installGeneratedValuesWorker(
            org.pangrova.coordinator.scheduler.placement.GeneratedValuesWorkerPlacement.Enrollment enrollment) {
        sourceReads.installGeneratedValuesWorker(enrollment);
    }

    /** Enroll the independent generated read Worker in the existing candidate and lease path. */
    public void installIcebergOssGeneratedSource(IcebergOssGeneratedSourceQualification installed) {
        sourceReads.installIcebergOssGeneratedSource(installed);
    }

    public void installGeneratedValuesReader(
            org.pangrova.coordinator.scheduler.placement.GeneratedValuesReadWorkerPlacement.Enrollment enrollment) {
        sourceReads.installGeneratedValuesReader(enrollment);
    }

    /** A graph can only be issued with both exchange and original stage owners. */
    public record StageServices(
            org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore stages,
            org.pangrova.persistence.generation.api.exchange.GenerationStageExchangeStore exchanges) {
        public StageServices {
            Objects.requireNonNull(stages);
            Objects.requireNonNull(exchanges);
        }
    }

    /** Runtime collaborators for durable artifact dispatch. */
    public record Dependencies(
            GenerationPageControl store,
            TaskScheduler scheduler,
            WorkerManager workerManager,
            TaskDispatcher taskDispatcher,
            CoordinatorTaskTracker taskTracker,
            String coordinatorId,
            LongSupplier epochSupplier,
            GenerationExecutionOwnership executionOwnership,
            GenerationPartitionPreparation preparation,
            Optional<StageServices> stages,
            GenerationMultipartJournal multipartJournal,
            org.pangrova.coordinator.query.execution.dispatch.dag.DAGDispatchEngine dagEngine,
            Consumer<org.pangrova.generation.api.job.GenerationJob> snapshotValidator,
            org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation
                    .CandidatePlanner receiptPlanner,
            java.util.function.Function<org.pangrova.generation.api.job.GenerationJob,
                    Optional<String>> terminalQualification,
            java.util.function.Function<org.pangrova.generation.api.job.GenerationJob,
                    Optional<String>> computeQualification,
            java.util.function.Function<org.pangrova.generation.api.job.GenerationJob,
                    java.util.Set<String>> typedOssWorkers) {
        public Dependencies(GenerationJobStore store, TaskScheduler scheduler, WorkerManager workerManager,
                TaskDispatcher taskDispatcher, CoordinatorTaskTracker taskTracker, String coordinatorId,
                LongSupplier epochSupplier, GenerationExecutionOwnership executionOwnership,
                org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore stages,
                org.pangrova.persistence.generation.api.exchange.GenerationStageExchangeStore exchanges,
                GenerationMultipartJournal multipartJournal,
                org.pangrova.coordinator.query.execution.dispatch.dag.DAGDispatchEngine dagEngine,
                Consumer<org.pangrova.generation.api.job.GenerationJob> snapshotValidator,
                org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation
                        .CandidatePlanner receiptPlanner,
                java.util.function.Function<org.pangrova.generation.api.job.GenerationJob,
                        Optional<String>> terminalQualification,
                java.util.function.Function<org.pangrova.generation.api.job.GenerationJob,
                        Optional<String>> computeQualification) {
            this(store, scheduler, workerManager, taskDispatcher, taskTracker, coordinatorId, epochSupplier,
                    executionOwnership, stages, Optional.of(new StageServices(stages, exchanges)), multipartJournal,
                    dagEngine, snapshotValidator, receiptPlanner, terminalQualification, computeQualification,
                    job -> java.util.Set.of());
        }

        public Dependencies(GenerationJobStore store, TaskScheduler scheduler, WorkerManager workerManager,
                TaskDispatcher taskDispatcher, CoordinatorTaskTracker taskTracker, String coordinatorId,
                LongSupplier epochSupplier, GenerationExecutionOwnership executionOwnership,
                org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore stages,
                org.pangrova.persistence.generation.api.exchange.GenerationStageExchangeStore exchanges,
                GenerationMultipartJournal multipartJournal,
                org.pangrova.coordinator.query.execution.dispatch.dag.DAGDispatchEngine dagEngine,
                Consumer<org.pangrova.generation.api.job.GenerationJob> snapshotValidator,
                org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation
                        .CandidatePlanner receiptPlanner,
                java.util.function.Function<org.pangrova.generation.api.job.GenerationJob,
                        Optional<String>> terminalQualification) {
            this(store, scheduler, workerManager, taskDispatcher, taskTracker, coordinatorId, epochSupplier,
                    executionOwnership, stages, exchanges, multipartJournal, dagEngine, snapshotValidator,
                    receiptPlanner, terminalQualification, job -> Optional.empty());
        }

        public Dependencies(GenerationJobStore store, TaskScheduler scheduler, WorkerManager workerManager,
                TaskDispatcher taskDispatcher, CoordinatorTaskTracker taskTracker, String coordinatorId,
                LongSupplier epochSupplier, GenerationExecutionOwnership executionOwnership,
                org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore stages,
                org.pangrova.persistence.generation.api.exchange.GenerationStageExchangeStore exchanges,
                GenerationMultipartJournal multipartJournal,
                org.pangrova.coordinator.query.execution.dispatch.dag.DAGDispatchEngine dagEngine,
                Consumer<org.pangrova.generation.api.job.GenerationJob> snapshotValidator,
                org.pangrova.coordinator.query.execution.dispatch.dag.control.DurableSourceReadPreparation
                        .CandidatePlanner receiptPlanner) {
            this(store, scheduler, workerManager, taskDispatcher, taskTracker, coordinatorId, epochSupplier,
                    executionOwnership, stages, exchanges, multipartJournal, dagEngine, snapshotValidator,
                    receiptPlanner, job -> Optional.empty(), job -> Optional.empty());
        }
    }

    /** Bounded lease and concurrency settings for durable artifact dispatch. */
    public record Settings(
            Duration leaseDuration,
            Duration retryBackoff,
            int maxInFlight) {}

    public DurableGenerationDispatcher(
            Dependencies dependencies, Settings settings, ExecutionTraceContextFactory traceContexts) {
        this(dependencies, settings, Clock.systemUTC(), traceContexts);
    }

    DurableGenerationDispatcher(Dependencies dependencies, Settings settings,
            Clock clock, ExecutionTraceContextFactory traceContexts) {
        java.util.Objects.requireNonNull(traceContexts, "traceContexts");
        Objects.requireNonNull(dependencies, "dependencies must not be null");
        Objects.requireNonNull(settings, "settings must not be null");
        this.store = Objects.requireNonNull(
                dependencies.store(), "store must not be null");
        this.multipartJournal = Objects.requireNonNull(dependencies.multipartJournal());
        this.snapshotValidator = Objects.requireNonNull(
                dependencies.snapshotValidator(), "snapshotValidator must not be null");
        this.scheduler = Objects.requireNonNull(
                dependencies.scheduler(), "scheduler must not be null");
        this.workerManager = Objects.requireNonNull(
                dependencies.workerManager(), "workerManager must not be null");
        this.taskDispatcher = Objects.requireNonNull(
                dependencies.taskDispatcher(), "taskDispatcher must not be null");
        this.taskTracker = Objects.requireNonNull(
                dependencies.taskTracker(), "taskTracker must not be null");
        if (dependencies.coordinatorId() == null
                || dependencies.coordinatorId().isBlank()) {
            throw new IllegalArgumentException("coordinatorId must not be blank");
        }
        this.coordinatorId = dependencies.coordinatorId();
        this.epochSupplier = Objects.requireNonNull(
                dependencies.epochSupplier(), "epochSupplier must not be null");
        this.executionOwnership = Objects.requireNonNull(
                dependencies.executionOwnership(), "executionOwnership");
        if (!coordinatorId.equals(executionOwnership.coordinatorId())) {
            throw new IllegalArgumentException(
                    "artifact dispatcher and execution owner must name the same Coordinator");
        }
        this.leaseDuration = requirePositiveDuration(
                settings.leaseDuration(), "leaseDuration");
        this.retryBackoff = requirePositiveDuration(
                settings.retryBackoff(), "retryBackoff");
        if (settings.maxInFlight() <= 0) {
            throw new IllegalArgumentException("maxInFlight must be positive");
        }
        this.maxInFlight = settings.maxInFlight();
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.sourceReads = new org.pangrova.coordinator.query.execution.dispatch.dag.control
                .DurableSourceReadPreparation(snapshotValidator, clock, dependencies.receiptPlanner(),
                        dependencies.terminalQualification(), dependencies.computeQualification(),
                        dependencies.typedOssWorkers());
        this.requestFactory = new GenerationDispatchRequestFactory(dependencies.preparation(), traceContexts, sourceReads);
        this.graphs = dependencies.stages().map(services -> {
            var runtime = new org.pangrova.coordinator.query.execution.dispatch.dag.control
                    .DurableStageRuntime.Dependencies(
                    services.stages(), workerManager, scheduler, epochSupplier, leaseDuration,
                    this::registerBeforeSend, this::attachAcknowledgement, services.exchanges(),
                    traceContexts, taskTracker::placementLoad, sourceReads);
            return new DurableGenerationGraphs(new DurableGenerationGraphs.Dependencies(
                    store, runtime, dependencies.dagEngine(), retryBackoff), clock);
        });
        this.partitions = new org.pangrova.coordinator.query.execution.dispatch.dag.runtime.StagePartitionDispatcher(
                taskDispatcher, new org.pangrova.coordinator.query.execution.dispatch.dag.handler.DispatchCanceller(
                        taskDispatcher, taskTracker), java.util.function.UnaryOperator.identity());
    }

    /** Executes one bounded, non-blocking reconciliation and dispatch pass. */
    public int pollOnce() {
        return pollLifecycle.poll(this::reconcileOnce);
    }

    private int reconcileOnce() {
        Instant now = clock.instant();
        reapAndRenew(now);
        settleOwnedJobs();
        int capacity = maxInFlight - active.size();
        if (capacity <= 0) {
            return 0;
        }
        long epoch = epochSupplier.getAsLong();
        if (epoch <= 0) {
            LOG.debug("event=artifact_dispatch_paused reason=no_active_owner_epoch");
            return 0;
        }
        recoverPublications(now);
        int dispatched = 0;
        boolean madeProgress;
        do {
            madeProgress = false;
            var workers = workerManager.getActiveWorkers();
            long largestGrant = workers.stream().mapToLong(this::unreservedMemory).max().orElse(0);
            if (largestGrant <= 0) break;
            for (var candidate : store.listRunnableJobs(capacity - dispatched, largestGrant, now)) {
                // An earlier dispatch in this pass may already have consumed the available credit.
                if (workers.stream().noneMatch(worker -> unreservedMemory(worker) >= candidate.maxMemoryBytes())) {
                    continue;
                }
                var jobKey = candidate.key();
                var claimed = claimAuthorizedPage(jobKey, epoch, now);
                if (claimed.isEmpty()) {
                    continue;
                }
                GenerationLease lease = claimed.orElseThrow();
                try {
                    dispatch(lease, now);
                    dispatched++;
                    madeProgress = true;
                    if (dispatched == capacity) {
                        break;
                    }
                } catch (org.pangrova.security.api.exception.AuthorizationDeniedException revoked) {
                    store.cancelJob(lease.tenantId(), lease.jobId(), revoked.getMessage(), now);
                    LOG.warn("event=artifact_dispatch_revoked jobId={} tenantId={} reason={}",
                            lease.jobId(), lease.tenantId(), revoked.getMessage());
                } catch (RuntimeException failure) {
                    var terminal = GenerationDispatchFailure.terminal(failure);
                    if (terminal.isPresent()) {
                        String reason = terminal.orElseThrow().getMessage();
                        store.cancelJob(lease.tenantId(), lease.jobId(), reason, now);
                        LOG.warn("event=artifact_dispatch_terminal jobId={} pageId={} reason={}",
                                lease.jobId(), lease.pageId(), reason);
                    } else {
                        retryLease(lease, failure.getMessage(), now);
                        LOG.warn("event=artifact_dispatch_prepare_failed jobId={} pageId={} reason={}",
                                lease.jobId(), lease.pageId(), failure.getMessage());
                    }
                }
            }
        } while (madeProgress && dispatched < capacity);
        return dispatched;
    }

    private java.util.Optional<GenerationLease> claimAuthorizedPage(
            org.pangrova.generation.api.identity.GenerationJobKey job, long epoch, Instant now) {
        var observed = store.findJob(job.tenantId(), job.jobId());
        try {
            var anchor = executionOwnership.acquire(job);
            if (anchor.isEmpty()) {
                return java.util.Optional.empty();
            }
            ownedJobs.put(job, anchor.orElseThrow());
            observed.ifPresent(snapshotValidator);
            if (graphs.filter(runtime -> runtime.resume(job, anchor.orElseThrow())).isPresent()) {
                return java.util.Optional.empty();
            }
            return store.claimNextPage(job.tenantId(), job.jobId(), anchor.orElseThrow(), epoch, leaseDuration, now);
        } catch (org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException unqualified) {
            deferUnqualifiedClaim(job, observed, unqualified, now);
            return java.util.Optional.empty();
        } catch (org.pangrova.connector.api.exception.SnapshotExpiredException expired) {
            store.cancelJob(job.tenantId(), job.jobId(), expired.getMessage(), now);
            LOG.warn("event=artifact_claim_snapshot_expired jobId={} tenantId={} reason={}",
                    job.jobId(), job.tenantId(), expired.getMessage());
            return java.util.Optional.empty();
        } catch (org.pangrova.security.api.exception.AuthorizationDeniedException revoked) {
            store.cancelJob(job.tenantId(), job.jobId(), revoked.getMessage(), now);
            LOG.warn("event=artifact_claim_revoked jobId={} tenantId={} reason={}",
                    job.jobId(), job.tenantId(), revoked.getMessage());
            return java.util.Optional.empty();
        }
    }


    private void deferUnqualifiedClaim(org.pangrova.generation.api.identity.GenerationJobKey key,
            java.util.Optional<org.pangrova.generation.api.job.GenerationJob> observed,
            org.pangrova.generation.api.exception.GenerationSourceUnqualifiedException unqualified, Instant now) {
        try {
            boolean deferred = observed.map(job -> store.deferUnqualifiedRunnableJob(
                    job, now.plus(retryBackoff), unqualified.getMessage(), now)).orElse(false);
            LOG.warn("event=artifact_claim_source_unqualified jobId={} tenantId={} deferred={} reason={}",
                    key.jobId(), key.tenantId(), deferred, unqualified.getMessage());
        } catch (org.pangrova.security.api.exception.AuthorizationDeniedException revoked) {
            store.cancelJob(key.tenantId(), key.jobId(), revoked.getMessage(), now);
            LOG.warn("event=artifact_claim_revoked jobId={} tenantId={} reason={}",
                    key.jobId(), key.tenantId(), revoked.getMessage());
        }
    }

    private void recoverPublications(Instant now) {
        if (!(store instanceof GenerationPublicationRecovery recovery)) {
            return;
        }
        for (var key : recovery.listReadyForPublication(maxInFlight, now)) {
            if (active.values().stream().anyMatch(a -> a.lease.tenantId().equals(key.tenantId())
                    && a.lease.jobId().equals(key.jobId()))) continue;
            var observed = recovery.findJob(key.tenantId(), key.jobId());
            if (observed.isEmpty()) continue;
            var admitted = observed.orElseThrow();
            // A ready-list candidate can finish or be revoked before its exact lookup.
            if (admitted.state() != GenerationJobState.READY_TO_PUBLISH
                    || admitted.completedPages() != admitted.expectedPages()
                    || !GenerationPublicationRecovery.supports(admitted)) continue;
            var acquired = executionOwnership.acquire(key);
            if (acquired.isEmpty()) continue;
            var anchor = acquired.orElseThrow();
            ownedJobs.put(key, anchor);
            snapshotValidator.accept(admitted);
            recovery.publishAccepted(key, anchor);
            settleOwnedJob(key, anchor);
        }
    }

    private void settleOwnedJobs() {
        for (var entry : ownedJobs.entrySet()) {
            settleOwnedJob(entry.getKey(), entry.getValue());
        }
    }

    private void settleOwnedJob(org.pangrova.generation.api.identity.GenerationJobKey key,
            org.pangrova.execution.api.ownership.ExecutionAnchor anchor) {
        boolean activePage = active.values().stream().anyMatch(attempt ->
                attempt.lease.tenantId().equals(key.tenantId()) && attempt.lease.jobId().equals(key.jobId()));
        if (activePage || graphs.filter(runtime -> runtime.isActive(key)).isPresent()) {
            return;
        }
        var job = store.findJob(key.tenantId(), key.jobId()).orElseThrow(() ->
                new IllegalStateException("owned artifact execution lost its exact durable job"));
        switch (job.state()) {
            case READY_TO_PUBLISH -> {
                executionOwnership.yield(anchor);
                ownedJobs.remove(key, anchor);
            }
            case PUBLISHED, FAILED, CANCELLED -> {
                executionOwnership.release(anchor);
                ownedJobs.remove(key, anchor);
            }
            default -> graphs.ifPresent(runtime -> runtime.resume(key, anchor));
        }
    }

    public int activeAttempts() {
        return active.size();
    }

    private long unreservedMemory(WorkerInfo worker) {
        long reserved = active.values().stream()
                .filter(attempt -> attempt.worker.workerId().equals(worker.workerId()))
                .mapToLong(attempt -> attempt.memoryGrantBytes)
                .sum();
        return Math.max(0, worker.availableMemoryBytes() - reserved);
    }

    private void registerBeforeSend(PreparedTask task, SubmitTaskRequest bound) {
        var identity = bound.taskRequest().getAttempt();
        String taskId = identity.getTaskId();
        var worker = task.worker();
        var attempt = preparedAttempt(task, identity);
        if (supportsMultipartControl(bound)) {
            attempt.multipart = new GenerationMultipartTaskControl(multipartJournal, task.evidence(),
                    () -> active.get(taskId) == attempt ? attempt.confirmedLease() : null, clock);
        }
        var output = org.pangrova.protocol.catalog.GenerationTaskContract.output(bound.taskRequest());
        if (!output.getWorkUnitId().equals(task.lease().pageId())) {
            throw new IllegalStateException("Durable dispatch changed the claimed generation page");
        }
        store.recordDispatch(task.lease(), worker.workerId(), worker.host(), worker.httpPort(),
                org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(bound.taskRequest()).toByteArray());
        if (active.putIfAbsent(taskId, attempt) != null) {
            throw new IllegalStateException("Duplicate exact durable task identity");
        }
    }

    private void attachAcknowledgement(PreparedTask task,
            java.util.concurrent.CompletableFuture<DispatchResult> acknowledgement) {
        String taskId = task.request().taskRequest().getAttempt().getTaskId();
        // A deadline failure can precede entry into transport. Keep the same
        // committed lease for ordinary drain/retry, but without a multipart control.
        var attempt = active.computeIfAbsent(taskId, ignored -> preparedAttempt(task, null));
        if (attempt.prepared != task) {
            throw new IllegalStateException("Duplicate exact durable task identity");
        }
        // The prepared evidence is needed during submission only. Release the
        // graph snapshot once the acknowledgement belongs to this active attempt.
        attempt.prepared = null;
        acknowledgement.whenComplete((result, failure) -> onDispatchSettled(taskId, result, failure));
    }

    private static ActiveAttempt preparedAttempt(PreparedTask task, TaskAttemptId boundIdentity) {
        return new ActiveAttempt(task.lease(), task.worker(), task.lease().expiresAt(),
                TaskMemoryGrant.totalBytes(task.request().taskRequest().getResourceGrant()), task, boundIdentity);
    }

    private static boolean supportsMultipartControl(SubmitTaskRequest bound) {
        return bound.taskRequest().getOperatorBindingsList().stream()
                .anyMatch(binding -> binding.getOutputArtifact().hasVerifiedMultipart());
    }

    /** Internal task control for an already-issued canonical attempt. No capability is exposed to a client. */
    @org.pangrova.common.api.annotation.Internal
    public Optional<GenerationMultipartControl> multipartControl(
            org.pangrova.coordination.api.membership.WorkerRegistrationIdentity peer, TaskAttemptId issued) {
        var attempt = active.get(issued.getTaskId());
        return attempt != null && issued.equals(attempt.boundIdentity)
                && attempt.worker.workerId().equals(peer.workerId())
                && attempt.worker.workerExecutionIdentity() != null
                && attempt.worker.workerExecutionIdentity().toProto().equals(issued.getWorkerExecutionIdentity())
                ? Optional.ofNullable(attempt.multipart) : Optional.empty();
    }

    private void dispatch(GenerationLease lease, Instant now) {
        GenerationDispatchRequestFactory.PreparedRequest prepared =
                requestFactory.prepare(lease, now);
        var support = sourceReads.workerSupport(prepared.evidence().job(), prepared.request());
        var typedOss = sourceReads.typedOssWorkerSupport(prepared.evidence().job(), prepared.request().taskRequest());
        List<WorkerInfo> candidates = scheduler.eligibleWorkersForTenant(
                prepared.maxMemoryBytes(), workerManager.getActiveWorkers(), lease.tenantId()).stream()
                .filter(candidate -> unreservedMemory(candidate) >= prepared.maxMemoryBytes())
                .filter(candidate -> support.test(candidate.capabilityInventory()))
                .filter(typedOss)
                .filter(candidate -> sourceReads.artifactOutputWorkerMatches(
                        lease.tenantId(), prepared.request().taskRequest(), candidate))
                .toList();
        WorkerInfo worker = scheduler.selectWorkerWithBindings(
                prepared.maxMemoryBytes(), candidates,
                prepared.bindings(), WorkerInfo::capabilityInventory)
                .orElseThrow(() -> workerSelectionFailure(
                        candidates, prepared.bindings(), prepared.maxMemoryBytes()));
        // A single partition needs the same original lease and fully bound attempt
        // as an exchange-backed graph, even if the Worker calls back before HTTP returns.
        var task = new PreparedTask(prepared.evidence(), worker, prepared.request());
        var issued = partitions.dispatch(task.request(), worker, bound -> registerBeforeSend(task, bound));
        attachAcknowledgement(task, issued.acknowledgement());
    }

    static IllegalStateException workerSelectionFailure(
            List<WorkerInfo> candidates,
            List<org.pangrova.protocol.v2.OperatorBinding> bindings,
            long requestedMemoryBytes) {
        List<WorkerInfo> capable = candidates.stream()
                .filter(worker -> WorkerCapabilityMatcher.supports(worker.capabilityInventory(), bindings))
                .toList();
        if (!capable.isEmpty() && capable.stream().allMatch(
                worker -> worker.availableMemoryBytes() < requestedMemoryBytes)) {
            long maximumAvailable = capable.stream()
                    .mapToLong(WorkerInfo::availableMemoryBytes)
                    .max().orElse(0);
            return new IllegalStateException(
                    "RESOURCE_EXHAUSTED: Native artifact memory grant "
                            + requestedMemoryBytes
                            + " bytes exceeds every capable Worker's available memory "
                            + "(maximum " + maximumAvailable + " bytes)");
        }
        return new IllegalStateException(
                "no active Worker satisfies exact capability, model, format, "
                        + "health and resource placement");
    }

    private void onDispatchSettled(
            String taskId, DispatchResult result, Throwable failure) {
        ActiveAttempt attempt = active.get(taskId);
        if (attempt == null) {
            return;
        }
        if (failure == null && result != null && taskId.equals(result.taskId())) {
            attempt.acknowledged = true;
            LOG.info("event=artifact_page_dispatched jobId={} pageId={} taskId={} workerId={}",
                    attempt.lease.jobId(), attempt.lease.pageId(), taskId,
                    attempt.worker.workerId());
            return;
        }
        String reason = failure != null ? rootMessage(failure)
                : "Worker acknowledged a different task identity";
        attempt.retryReason = reason;
        attempt.cancelling = true;
        cancelActiveTask(taskId, attempt);
    }

    private void reapAndRenew(Instant now) {
        for (Map.Entry<String, ActiveAttempt> entry : active.entrySet()) {
            reconcileAttempt(entry.getKey(), entry.getValue(), now);
        }
    }

    private void reconcileAttempt(
            String taskId, ActiveAttempt attempt, Instant now) {
        var receipt = taskTracker.executionDrainReceipt(taskId);
        if (receipt.isPresent()) {
            retireDrainedAttempt(taskId, attempt, receipt.orElseThrow(), now);
            return;
        }
        if (attempt.cancelling) {
            cancelActiveTask(taskId, attempt);
            return;
        }
        ScheduledTaskState state = findTaskState(taskId, attempt);
        if (state == ScheduledTaskState.FINISHED || state == ScheduledTaskState.FAILED
                || state == ScheduledTaskState.ABANDONED) return;
        renewAttemptIfDue(taskId, attempt, now);
    }

    private ScheduledTaskState findTaskState(
            String taskId, ActiveAttempt attempt) {
        try {
            return taskTracker.getTaskState(attempt.lease.executionAnchor().executionId(), taskId);
        } catch (IllegalArgumentException gone) {
            throw new IllegalStateException(
                    "Exact artifact attempt disappeared without a drain receipt: " + taskId, gone);
        }
    }

    private void retireDrainedAttempt(String taskId, ActiveAttempt attempt,
            org.pangrova.protocol.v2.TaskReport receipt, Instant now) {
        if (receipt.getState() == org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED) {
            // The physical drain can precede the terminal HTTP publication. Keep
            // the issued identity until the same FINISHED fact is durably accepted.
            if (!attempt.acknowledged || !taskTracker.finishedPublicationComplete(receipt)) return;
        }
        // A direct seal may own an unaccepted observer obligation without a report publication.
        // Replay its retained fact rather than reissuing another remote cancellation.
        try {
            if (!taskTracker.retryRetainedExecutionDrain(taskId, receipt.getAttempt().getQueryOrJobId())) return;
        } catch (RuntimeException rejected) {
            LOG.warn("event=artifact_drain_observer_pending taskId={}", taskId, rejected);
            return;
        }
        if (attempt.retryReason != null
                || receipt.getState() != org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED) {
            retryLease(attempt.lease, attempt.retryReason == null
                    ? "Native background task terminated: " + receipt.getState() : attempt.retryReason, now);
        }
        taskTracker.removeDeadline(taskId);
        taskTracker.unregisterDrainedTask(receipt);
        active.remove(taskId, attempt);
    }

    private void renewAttemptIfDue(
            String taskId, ActiveAttempt attempt, Instant now) {
        Instant renewAt = attempt.expiresAt.minus(leaseDuration.dividedBy(3));
        if (now.isBefore(renewAt)) {
            return;
        }
        Optional<Instant> renewed;
        try {
            renewed = store.renewPage(attempt.lease, leaseDuration, now);
        } catch (RuntimeException unavailableOrRevoked) {
            if (unavailableOrRevoked instanceof org.pangrova.security.api.exception.AuthorizationDeniedException) {
                cancelRevokedJob(attempt.lease, unavailableOrRevoked.getMessage(), now);
            }
            LOG.warn("event=artifact_renewal_denied taskId={} reason={}", taskId, unavailableOrRevoked.getMessage());
            renewed = Optional.empty();
        }
        if (renewed.isPresent()) {
            attempt.expiresAt = renewed.orElseThrow();
        } else {
            attempt.cancelling = true;
            cancelActiveTask(taskId, attempt);
        }
    }

    private void cancelRevokedJob(GenerationLease lease, String reason, Instant now) {
        try {
            store.cancelJob(lease.tenantId(), lease.jobId(), reason, now);
        } catch (RuntimeException unavailable) {
            LOG.error("event=artifact_revocation_record_failed jobId={}", lease.jobId(), unavailable);
        }
    }

    private void cancelActiveTask(String taskId, ActiveAttempt attempt) {
        cancelActiveTask(taskId, attempt, issued ->
                taskDispatcher.cancelTask(issued, attempt.worker.host(), attempt.worker.httpPort()));
    }

    private SchedulerCancelResult cancelActiveTask(String taskId, ActiveAttempt attempt,
            Function<SubmitTaskRequest, SchedulerCancelResult> requestSeal) {
        try {
            var issued = taskTracker.getTaskRequest(taskId);
            if (issued == null) throw new IllegalStateException("Cannot seal an unissued artifact attempt: " + taskId);
            var cancelled = requestSeal.apply(issued);
            if (cancelled.isSuccess()) taskTracker.recordExecutionDrain(issued, cancelled.executionDrainReceipt());
            if (cancelled.status() == org.pangrova.coordinator.enums.SchedulerCancellationStatus.FAILED) {
                LOG.warn("event=artifact_native_cancel_rejected taskId={} deadline={} reason={}",
                        taskId, attempt.lease.expiresAt(), cancelled.errorMessage());
            }
            return cancelled;
        } catch (RuntimeException unavailable) {
            LOG.warn("event=artifact_native_cancel_failed taskId={} deadline={}",
                    taskId, attempt.lease.expiresAt(), unavailable);
            return SchedulerCancelResult.failed(rootMessage(unavailable), true);
        }
    }

    private void retryLease(GenerationLease lease, String reason, Instant now) {
        GenerationLeaseRetry.retry(store, lease, now.plus(retryBackoff), reason, now);
    }

    private static String rootMessage(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null) {
            current = current.getCause();
        }
        String value = current.getMessage();
        return value == null || value.isBlank()
                ? current.getClass().getSimpleName() : value;
    }

    @Override
    public void close() {
        pollLifecycle.close(this::cleanupOwnedWork);
    }

    private void cleanupOwnedWork() {
        Throwable failure = null;
        for (var key : ownedJobs.keySet()) {
            try {
                graphs.ifPresent(runtime -> runtime.cancel(key));
            } catch (RuntimeException | Error cleanup) {
                failure = appendFailure(failure, cleanup);
            }
        }
        active.values().forEach(attempt -> attempt.cancelling = true);
        try {
            awaitShutdownDrains();
        } catch (RuntimeException | Error cleanup) {
            failure = appendFailure(failure, cleanup);
        }
        if (!active.isEmpty()) {
            failure = appendFailure(failure, new IllegalStateException(
                    "Artifact shutdown retains " + active.size()
                            + " exact attempts awaiting execution drain receipts"));
        }
        rethrowCleanupFailure(failure);
        for (var entry : ownedJobs.entrySet()) {
            try {
                executionOwnership.yield(entry.getValue());
                ownedJobs.remove(entry.getKey(), entry.getValue());
            } catch (RuntimeException | Error cleanup) {
                failure = appendFailure(failure, cleanup);
            }
        }
        rethrowCleanupFailure(failure);
    }

    private void awaitShutdownDrains() {
        awaitShutdownDrains(active.keySet(), taskTracker,
                (taskId, receipt) -> retireDrainedAttempt(taskId, active.get(taskId), receipt, clock.instant()),
                (taskId, timeout) -> {
                    var attempt = active.get(taskId);
                    return cancelActiveTask(taskId, attempt, issued ->
                            taskDispatcher.cancelTask(
                                    issued, attempt.worker.host(), attempt.worker.httpPort(), timeout));
                }, SHUTDOWN_DRAIN_TIMEOUT);
    }

    /** Reconciles physical exit and publication within the remaining shutdown budget. */
    static void awaitShutdownDrains(Set<String> activeTaskIds, CoordinatorTaskTracker tracker,
            BiConsumer<String, TaskReport> retire, BiFunction<String, Duration, SchedulerCancelResult> seal,
            Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        Set<String> completedSeals = new HashSet<>();
        while (!activeTaskIds.isEmpty()) {
            Throwable failure = null;
            for (String taskId : activeTaskIds) {
                try {
                    var receipt = tracker.executionDrainReceipt(taskId);
                    var remaining = deadline - System.nanoTime();
                    if (receipt.isEmpty() && remaining > 0 && !completedSeals.contains(taskId)) {
                        var result = seal.apply(taskId, Duration.ofNanos(
                                Math.min(remaining, SHUTDOWN_SEAL_RPC_LIMIT.toNanos())));
                        if (!result.retryable()) completedSeals.add(taskId);
                        receipt = tracker.executionDrainReceipt(taskId);
                    }
                    receipt.ifPresent(drained -> retire.accept(taskId, drained));
                } catch (RuntimeException | Error cleanup) {
                    failure = appendFailure(failure, cleanup);
                }
            }
            rethrowCleanupFailure(failure);
            long remaining = deadline - System.nanoTime();
            if (activeTaskIds.isEmpty() || remaining <= 0) return;
            try {
                TimeUnit.NANOSECONDS.sleep(Math.min(remaining,
                        TimeUnit.MILLISECONDS.toNanos(DRAIN_CHECK_INTERVAL_MILLIS)));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted awaiting artifact execution drain receipts", interrupted);
            }
        }
    }

    private static Throwable appendFailure(Throwable existing, Throwable added) {
        if (existing == null) return added;
        existing.addSuppressed(added);
        return existing;
    }

    private static void rethrowCleanupFailure(Throwable failure) {
        if (failure instanceof RuntimeException runtime) throw runtime;
        if (failure instanceof Error error) throw error;
    }

    private static final class ActiveAttempt {
        private final GenerationLease lease;
        private final WorkerInfo worker;
        private final long memoryGrantBytes;
        private PreparedTask prepared;
        private final TaskAttemptId boundIdentity;
        private GenerationMultipartControl multipart;
        private volatile Instant expiresAt;
        private volatile boolean acknowledged;
        private volatile boolean cancelling;
        private volatile String retryReason;

        private ActiveAttempt(GenerationLease lease, WorkerInfo worker, Instant expiresAt,
                long memoryGrantBytes, PreparedTask prepared, TaskAttemptId boundIdentity) {
            this.lease = lease;
            this.worker = worker;
            this.expiresAt = expiresAt;
            this.memoryGrantBytes = memoryGrantBytes;
            this.prepared = prepared;
            this.boundIdentity = boundIdentity;
        }

        private GenerationLease confirmedLease() {
            return lease.withConfirmedExpiry(expiresAt);
        }
    }
}
