package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.persistence.workflow.postgresql.generation.PostgresGenerationStores;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;

import org.pangrova.server.coordinator.lifecycle.PangrovaCoordinator;
import org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerHealthScheduler;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.coordination.api.membership.CoordinatorRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;

/**
 * Bootstraps the HA coordination, worker health monitoring, and task timeout checking.
 *
 * <p>Accepts a {@link DistributedLease} for distributed leader election.
 * The Server composition root selects the lease backend; this bootstrap does not
 * replace it. Execution anchors use the bound durable authority or the explicit
 * non-durable Memory path.</p>
 *
 * <h3>Task 38 / G-META-02: Catalog divergence detection</h3>
 * <p>When a {@link CatalogRegistry} is configured,
 * the failover callback calls {@link CatalogRegistry#reconcileFromStore()} to detect
 * and repair any divergence between the local in-memory catalog registry and the
 * authoritative shared store. This ensures the newly promoted leader has a consistent
 * catalog view even if invalidation-log propagation was delayed.</p>
 *
 * <h3>Task 51 / SI-6: Owner-scoped journal recovery with grace window</h3>
 * <p>Journal recovery is owner-scoped: when a previous leader is known, only journal
 * entries owned by that coordinator are replayed. A worker-liveness grace window
 * (default 60s) prevents premature query failure for workers that have not yet
 * re-registered with the new leader after failover.</p>
 */
final class HighAvailabilityBootstrap {

    private static final Logger LOG = LoggerFactory.getLogger(HighAvailabilityBootstrap.class);

    private final CoordinatorBootstrapConfig config;
    private final HighAvailabilityCoordinationService haService;
    private final boolean queryOnly;
    private final Optional<CoordinatorRegistry> coordinatorRegistry;
    private final CatalogRegistry catalogRegistry;
    private final boolean durableExecutionAnchors;
    private final org.pangrova.persistence.generation.api.job.GenerationJobStore artifactExecutions;
    private QueryManager queryManager;
    private WorkerManager workerManager;
    private CoordinatorTaskTracker taskTracker;
    private ScheduledExecutorService schedulerExecutor;
    private QueryBootstrap query;
    private PangrovaCoordinator coordinator;
    private WorkerHealthScheduler healthScheduler;
    private final AtomicBoolean executionRecoveryRunning = new AtomicBoolean();
    private volatile boolean querySchedulingStopped;
    private volatile java.util.concurrent.ScheduledFuture<?> recoveryFuture;
    private volatile java.util.concurrent.ScheduledFuture<?> taskTimeoutFuture;

    HighAvailabilityBootstrap(CoordinatorBootstrapConfig config,
            Optional<DistributedLease> controlLease, Optional<CoordinatorRegistry> coordinatorRegistry,
            DataSource dataSource,
            CoordinatorExecutionAuthority executionAuthority, CurrentModelAuthority modelAuthority,
            CatalogRegistry catalogRegistry, MetricsProvider metrics) {
        this.config = config;
        this.coordinatorRegistry = coordinatorRegistry;
        this.catalogRegistry = catalogRegistry;
        durableExecutionAnchors = executionAuthority != null;
        if (dataSource != null && !durableExecutionAnchors) {
            throw new IllegalStateException("durable HA requires the process-wide execution authority binding");
        }
        var anchors = durableExecutionAnchors ? executionAuthority.backend()
                : new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore();
        artifactExecutions = dataSource != null
                ? new PostgresGenerationStores(modelAuthority, CoordinatorTableWriteAuthority.create())
                        .builds(dataSource)
                : null;
        queryOnly = controlLease.isEmpty();
        if (queryOnly && (!durableExecutionAnchors || coordinatorRegistry.isPresent() || dataSource != null
                || !config.role().isQuery() || config.role().isMaintenance())) {
            throw new IllegalStateException("External membership requires a dedicated durable query process");
        }
        if (coordinatorRegistry.isEmpty()) {
            haService = HighAvailabilityCoordinationService.withExternalMembership(
                    executionAuthority, controlLease, metrics);
        } else {
            haService = new HighAvailabilityCoordinationService(controlLease.orElseThrow(),
                    HighAvailabilityCoordinationService.CoordinationConfig.defaults(),
                    anchors, durableExecutionAnchors ? metrics : null);
            if (durableExecutionAnchors) haService.bindExecutionAuthority(executionAuthority);
        }
    }

    void start(QueryBootstrap queryBootstrap, int httpPort) {
        query = queryBootstrap;
        queryManager = queryBootstrap.queryManager();
        workerManager = queryBootstrap.workerManager();
        taskTracker = queryBootstrap.taskTracker();
        schedulerExecutor = queryBootstrap.schedulerExecutor();
        coordinatorRegistry.ifPresent(registry -> haService.setCoordinatorRegistry(
                registry, config.coordinatorTransportAdvertisedHost(), httpPort));
        startHealthScheduler();
        startHA();
    }

    void shutdown() {
        CoordinatorShutdownSequence.drainQueries(coordinator);
        stopQueryScheduling();
        CoordinatorShutdownSequence.stopHealthScheduler(healthScheduler, schedulerExecutor);
        // BUG-D24 fix: close the HA service to release the leader lease,
        // persist orphaned queries, and unregister from the coordinator registry.
        // Without this, graceful shutdown leaves a stale lease (delaying failover),
        // loses in-flight queries, and leaves a stale registry entry.
        haService.close();
    }

    /** Cancels future query-producing callbacks; the assembly still joins their actual executor before retirement. */
    void stopQueryScheduling() {
        querySchedulingStopped = true;
        if (recoveryFuture != null) recoveryFuture.cancel(false);
        if (taskTimeoutFuture != null) taskTimeoutFuture.cancel(false);
        if (healthScheduler != null) healthScheduler.stop();
    }

    private void startHealthScheduler() {
        healthScheduler = new WorkerHealthScheduler(
                workerManager, this::onDeadWorker, schedulerExecutor,
                config.workerHealthCheckIntervalMs());
        healthScheduler.start();
        startTaskTimeoutChecker();
        LOG.info("Phase: HealthScheduler -- started");
    }

    private void startHA() {
        coordinator = new PangrovaCoordinator(
                config.coordinatorId(), queryManager, workerManager, haService);
        coordinator.start();
        if (queryOnly) {
            haService.start(config.coordinatorId());
            return;
        }
        // BUG-D30 fix: Register failover callback BEFORE start() because start()
        // may immediately win the election and trigger notifyFailover(). If the
        // callback is registered after start(), the new leader has an empty worker
        // list until the first heartbeat cycle.
        haService.onFailover(id -> {
            workerManager.loadFromRegistry();
            // Task 38 / G-META-02: reconcile catalog registry with authoritative store
            // on leader promotion to detect and repair peer divergence.
            reconcileCatalogRegistry();
            // Election can run inline at startup. A recovered Worker must be able to
            // call back for its original file and publication authority first.
            if (recoveryFuture != null) recoverExpiredJournalState();
        });
        haService.start(config.coordinatorId());
        LOG.info("Phase: HA -- coordinator registered as leader candidate");
    }

    /** Start only after the authenticated HTTP and file custody endpoints accept callbacks. */
    void startJournalRecovery() {
        // The recovered task-drain journal belongs to the relational recovery path.
        // Do not claim or yield an execution against an unrelated local projection.
        if (queryOnly || !durableExecutionAnchors) return;
        // The initial poll also covers an election that completed before the transport started.
        recoveryFuture = schedulerExecutor.scheduleWithFixedDelay(
                () -> org.pangrova.common.concurrency.ExecutorDrain.runOwned(
                        schedulerExecutor, this::recoverExecutionsIfControlLeader),
                0, config.workerHealthCheckIntervalMs(), TimeUnit.MILLISECONDS);
    }

    /**
     * Task 38 / G-META-02: Reconcile the local catalog registry with the authoritative
     * shared store at leader election time. Detects and repairs peer divergence:
     * catalogs added or dropped by peers while this node was standby.
     */
    private void reconcileCatalogRegistry() {
        if (catalogRegistry == null) {
            return;
        }
        try {
            CatalogRegistry.DivergenceReport report = catalogRegistry.reconcileFromStore();
            if (!report.isEmpty()) {
                LOG.info("event=catalog_divergence_repaired loaded={} removed={} loadFailed={}",
                        report.loaded().size(), report.removed().size(), report.loadFailed().size());
            }
        } catch (Exception e) {
            LOG.error("event=catalog_reconcile_failed error={}", e.getMessage(), e);
        }
    }

    /**
     * Claims durable orphans and resolves their issued resources without constructing a new runnable DAG.
     * Active peers are never included. Recovery is bounded by the reclaimer batch size.
     */
    private void recoverExpiredJournalState() {
        if (querySchedulingStopped || !durableExecutionAnchors
                || !executionRecoveryRunning.compareAndSet(false, true)) {
            return;
        }
        java.util.List<ExecutionAnchor> claimed = java.util.List.of();
        try {
            claimed = haService.claimExpiredExecutions(256);
            if (claimed.isEmpty()) {
                return;
            }
            var ordinaryClaims = claimed.stream()
                    .filter(anchor -> !isArtifactExecution(anchor) && !isStageImport(anchor))
                    .toList();
            var deferredWrites = query.recoverWriteCommitIntents(ordinaryClaims);
            var queryIds = ordinaryClaims.stream()
                    .map(ExecutionAnchor::executionId)
                    .filter(id -> !deferredWrites.contains(id))
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            var observed = new java.util.HashSet<>(query.observedRecoveryExecutions(queryIds));
            observed.addAll(query.observedCompactionRecoveries(ordinaryClaims, queryIds));
            settleRecoveryClaims(claimed, queryIds, observed);
            query.trackRecoveredTaskDrains(ordinaryClaims.stream()
                    .filter(anchor -> observed.contains(anchor.executionId()))
                    .toList());
            LOG.info("event=execution_anchor_recovery_completed queriesClaimed={} withJournalEvidence={}",
                    claimed.size(), observed.size());
        } catch (Exception e) {
            // Yield the exact grants and keep the durable evidence for the next recovery pass.
            for (ExecutionAnchor anchor : claimed) {
                haService.yieldExecution(anchor);
            }
            LOG.error("event=coordinator_alarm severity=CRITICAL component=execution_anchor_recovery "
                    + "message=\"journal recovery could not complete; claims yielded for retry\" "
                    + "error={}", e.getMessage(), e);
        } finally {
            executionRecoveryRunning.set(false);
        }
    }

    private void settleRecoveryClaims(java.util.List<ExecutionAnchor> claimed, Set<String> eligible,
            Set<String> observed) {
        for (ExecutionAnchor anchor : claimed) {
            if (isStageImport(anchor)) {
                query.recoverStageImport(anchor);
                continue;
            }
            var artifact = artifactJob(anchor);
            if (artifact.isPresent()) {
                var key = artifact.orElseThrow();
                var job = artifactExecutions.findJob(key.tenantId(), key.jobId()).orElseThrow(() ->
                        new IllegalStateException("artifact recovery association lost its exact job"));
                if (job.state() == org.pangrova.generation.api.enums.GenerationJobState.PUBLISHED
                        || job.state() == org.pangrova.generation.api.enums.GenerationJobState.FAILED
                        || job.state() == org.pangrova.generation.api.enums.GenerationJobState.CANCELLED) {
                    haService.releaseRecoveryClaim(anchor);
                }
                continue;
            }
            // Admission is committed before dispatch. A local projection or a logical terminal
            // event does not prove that every originally issued attempt has actually exited.
            if (eligible.contains(anchor.executionId()) && !observed.contains(anchor.executionId())
                    && queryManager.getStateMachine(anchor.executionId()) == null) {
                haService.releaseRecoveryClaim(anchor);
            }
        }
    }

    private static boolean isStageImport(ExecutionAnchor anchor) {
        return anchor.executionId().startsWith("stage-import:");
    }

    private static boolean isArtifactExecution(ExecutionAnchor anchor) {
        return anchor.executionId().startsWith("artifact:");
    }

    private java.util.Optional<org.pangrova.generation.api.identity.GenerationJobKey> artifactJob(
            ExecutionAnchor anchor) {
        if (!isArtifactExecution(anchor)) {
            return java.util.Optional.empty();
        }
        if (artifactExecutions == null) {
            throw new IllegalStateException("artifact recovery requires its durable routing store");
        }
        return java.util.Optional.of(artifactExecutions.findExecutionJob(anchor.executionId()).orElseThrow(() ->
                new IllegalStateException("artifact recovery has no exact durable association")));
    }

    private void recoverExecutionsIfControlLeader() {
        try {
            if (haService.isLeader(config.coordinatorId())) {
                recoverExpiredJournalState();
            }
        } catch (RuntimeException failure) {
            LOG.error("event=execution_anchor_recovery_poll_failed error={}",
                    failure.getMessage(), failure);
        }
    }

    private void startTaskTimeoutChecker() {
        long intervalMs = config.workerHealthCheckIntervalMs();
        taskTimeoutFuture = schedulerExecutor.scheduleAtFixedRate(
                () -> org.pangrova.common.concurrency.ExecutorDrain.runOwned(
                        schedulerExecutor, this::checkTaskLiveness),
                intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        LOG.info("Phase: TaskTimeoutChecker -- started (taskTimeout={}s)",
                config.effectiveTaskTimeoutSeconds());
    }

    private void checkTaskLiveness() {
        CoordinatorShutdownSequence.checkTaskTimeouts(taskTracker, queryManager);
        // A healthy replacement can arrive before the predecessor's heartbeat times out.
        var lost = taskTracker.pendingOutputsOnSupersededWorkers(workerManager.getAllWorkers());
        for (var output : lost) {
            var state = queryManager.getStateMachine(output.queryId());
            if (state == null || state.isTerminal()) continue;
            var endpoint = state.status().endpoint();
            if (endpoint != null && endpoint.host().equals(output.host()) && endpoint.port() == output.port()) {
                queryManager.onTaskFailed(output.queryId(), new QueryFailure(
                        PangrovaErrorCode.WORKER_LOST.getCode(), "WORKER_LOST",
                        "The Worker serving this query's Flight result was replaced"));
            }
        }
    }

    private void onDeadWorker(String workerId) {
        CoordinatorShutdownSequence.onDeadWorker(
                workerId, taskTracker, queryManager, query::retryTaskOnDeadWorker);
    }

    /** Provides the shared authority when assembling query and HTTP services. */
    HighAvailabilityCoordinationService haService() {
        return haService;
    }
}
