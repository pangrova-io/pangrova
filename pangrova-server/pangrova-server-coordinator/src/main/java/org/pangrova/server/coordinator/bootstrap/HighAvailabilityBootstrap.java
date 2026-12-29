package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.server.coordinator.lifecycle.PangrovaCoordinator;
import org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.query.api.error.QueryFailure;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerHealthScheduler;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Query scheduling and task health for a registered MetaServer process.
 * Membership and control leases belong to the Meta runtime. Query recovery
 * must use the original Meta execution grant and its task-drain evidence.
 */
final class HighAvailabilityBootstrap {

    private static final Logger LOG = LoggerFactory.getLogger(HighAvailabilityBootstrap.class);

    private final CoordinatorBootstrapConfig config;
    private final HighAvailabilityCoordinationService haService;
    private QueryManager queryManager;
    private WorkerManager workerManager;
    private CoordinatorTaskTracker taskTracker;
    private ScheduledExecutorService schedulerExecutor;
    private QueryBootstrap query;
    private PangrovaCoordinator coordinator;
    private WorkerHealthScheduler healthScheduler;
    private volatile java.util.concurrent.ScheduledFuture<?> taskTimeoutFuture;

    HighAvailabilityBootstrap(CoordinatorBootstrapConfig config, CoordinatorExecutionAuthority executionAuthority,
            CoordinatorMetaRuntime runtime, MetricsProvider metrics) {
        if (!config.role().isQuery() || executionAuthority == null
                || !config.coordinatorId().equals(executionAuthority.coordinatorId())
                || !(executionAuthority.backend() instanceof MetaExecutionAnchorStore)) {
            throw new IllegalStateException("Query scheduling requires the process-wide Meta execution authority");
        }
        this.config = config;
        boolean elect = config.ddlLeaderRoutingEnabled();
        if (elect && !config.role().isMaintenance()) {
            throw new IllegalStateException("Coordinator control requires a combined Meta host");
        }
        java.util.Objects.requireNonNull(runtime, "runtime");
        haService = HighAvailabilityCoordinationService.withExternalMembership(executionAuthority,
                elect ? Optional.of(MetaLeadershipLease.control(budget -> runtime.executionAnchorAuthority(
                        CoordinatorMetaRuntime.MAX_EXECUTION_ANCHORS, budget))) : Optional.empty(), metrics);
        if (elect) haService.setExternalLeaderLookup(runtime::readLeaderEndpoint);
    }

    void start(QueryBootstrap queryBootstrap) {
        query = queryBootstrap;
        queryManager = queryBootstrap.queryManager();
        workerManager = queryBootstrap.workerManager();
        taskTracker = queryBootstrap.taskTracker();
        schedulerExecutor = queryBootstrap.schedulerExecutor();
        startHealthScheduler();
        startHA();
    }

    /** The control owner must settle while the enrolled process is still Ready. */
    void stopControl() {
        haService.stopExternalControl();
    }

    void shutdown() {
        CoordinatorShutdownSequence.drainQueries(coordinator);
        stopQueryScheduling();
        CoordinatorShutdownSequence.stopHealthScheduler(healthScheduler, schedulerExecutor);
        // The HA process owns the single bulk yield, after physical drain and scheduler termination.
        haService.close();
    }

    /** Cancels future query-producing callbacks; the assembly still joins their actual executor before retirement. */
    void stopQueryScheduling() {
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
                config.coordinatorId(), queryManager, workerManager);
        coordinator.start();
        haService.start(config.coordinatorId());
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
