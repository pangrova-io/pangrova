package org.pangrova.server.coordinator.lifecycle;

import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.worker.WorkerManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Top-level coordinator entry point.
 * Seals admission and completes physical drain before the HA owner relinquishes its grants.
 */
public class PangrovaCoordinator {

    private static final Logger LOG = LoggerFactory.getLogger(PangrovaCoordinator.class);
    private static final long SHUTDOWN_TIMEOUT_MS = 30_000;

    private final String coordinatorId;
    private final QueryManager queryManager;
    private final WorkerManager workerManager;
    private final org.pangrova.server.coordinator.bootstrap.lifecycle.CoordinatorLifecycleAdmission lifecycle =
            new org.pangrova.server.coordinator.bootstrap.lifecycle.CoordinatorLifecycleAdmission();

    public PangrovaCoordinator(String coordinatorId, QueryManager queryManager, WorkerManager workerManager) {
        this.coordinatorId = checkNotNull(coordinatorId, "coordinatorId must not be null");
        this.queryManager = checkNotNull(queryManager, "queryManager must not be null");
        this.workerManager = checkNotNull(workerManager, "workerManager must not be null");
    }

    public void start() {
        lifecycle.beginStart();
        lifecycle.endStart(true);
        LOG.info("event=coordinator_started coordinatorId={}", coordinatorId);
    }

    /**
     * Seal local admission before awaiting physical cleanup. A timeout leaves shutdown sealed and
     * retryable. Only after this succeeds may the HA service close and yield its process grants.
     */
    public void stop() {
        lifecycle.close(() -> {
            drain();
            finishInFlight();
            LOG.info("event=coordinator_stopped coordinatorId={}", coordinatorId);
        });
    }

    public boolean isRunning() {
        return lifecycle.isRunning();
    }

    public QueryManager getQueryManager() {
        return queryManager;
    }

    public WorkerManager getWorkerManager() {
        return workerManager;
    }

    private void drain() {
        queryManager.setAcceptingQueries(false);
        LOG.info("event=drain_started coordinatorId={}", coordinatorId);
    }

    private void finishInFlight() {
        boolean completed = queryManager.awaitAllQueries(SHUTDOWN_TIMEOUT_MS);
        if (completed) {
            LOG.info("event=drain_completed coordinatorId={}", coordinatorId);
        } else {
            throw new IllegalStateException("Coordinator still owns physical query cleanup: " + coordinatorId);
        }
    }
}
