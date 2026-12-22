package org.pangrova.coordinator.scheduler.placement;

import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.StageResourceGrant;

/**
 * Strategy for selecting a Worker and computing resource limits for task dispatch.
 * Extracted from DAGDispatchEngine to allow cross-package usage without
 * depending on the engine class.
 */
public interface WorkerSelector {

    int MAX_TASKS_PER_WORKER = 4;

    /** Selects a Worker for the given tenant. */
    WorkerInfo select(String tenantId);

    /** Selects an eligible Worker satisfying an exact server-owned capability predicate. */
    default WorkerInfo selectMatching(String tenantId, java.util.function.Predicate<WorkerInfo> requirement) {
        WorkerInfo selected = select(tenantId);
        if (!requirement.test(selected)) {
            throw new org.pangrova.scheduler.api.exception.NoAvailableWorkerException(
                    "Selected Worker does not satisfy the required capability");
        }
        return selected;
    }

    /** Binds a stage's placement scope before any task in its cohort is submitted. */
    default WorkerSelector bindStagePlacement(String tenantId) { return this; }

    /** Select a registered CDC backend that can fund the fixed task reservation before issuance. */
    default WorkerInfo selectForCdc(String tenantId, long fixedBytes) {
        if (fixedBytes < 0) throw new IllegalArgumentException("Negative CDC memory reservation");
        return selectMatching(tenantId, worker ->
                worker.cdcIngestSupported() && worker.availableMemoryBytes() >= fixedBytes);
    }

    /** Count eligible CDC targets. A selector without cohort visibility can certify at most one. */
    default int eligibleCdcWorkers(String tenantId, long fixedBytes) {
        try {
            selectForCdc(tenantId, fixedBytes);
            return 1;
        } catch (org.pangrova.scheduler.api.exception.NoAvailableWorkerException unavailable) {
            return 0;
        }
    }

    /**
     * Returns the number of active workers available for task dispatch.
     * Used to cap intermediate stage parallelism to cluster capacity.
     * Default returns {@link Integer#MAX_VALUE} (no cap) for implementations
     * that do not track worker count.
     */
    default int activeWorkerCount() {
        return Integer.MAX_VALUE;
    }

    /** Rechecks live tenant, operator and exact Worker incarnation at every Local shuffle dispatch. */
    default WorkerInfo requireLocalWorker(String tenantId, WorkerInfo original,
            java.util.List<org.pangrova.protocol.v2.OperatorBinding> bindings) {
        var selected = selectForBindings(tenantId, java.util.List.of(), bindings);
        if (original.workerExecutionIdentity() == null || !original.workerId().equals(selected.workerId())
                || !original.workerExecutionIdentity().equals(selected.workerExecutionIdentity())) {
            throw new org.pangrova.scheduler.api.exception.NoAvailableWorkerException("Local shuffle Worker changed");
        }
        return selected;
    }

    /** Estimates the greatest default Driver grant with one concurrent stage. */
    default int estimateMaximumTaskDrivers(int activeWorkers, int parallelism) { return 0; }

    /** Computes a task grant that fits the exact selected Worker. */
    StageResourceGrant computeResourceLimit(
            int parallelism, int concurrentStages, WorkerInfo selectedWorker);

    /** Computes one shared grant for every task assigned to an exact Worker in a complete cohort. */
    default StageResourceGrant computeCohortResourceLimit(int parallelism, int concurrentStages,
            WorkerInfo selectedWorker, int tasksOnWorker) {
        return computeResourceLimit(parallelism, concurrentStages, selectedWorker);
    }

    /** Places a task while accounting for the count already assigned by this complete cohort. */
    default WorkerInfo selectCohortWorker(String tenantId, List<String> paths, List<OperatorBinding> bindings,
            long work, Map<WorkerExecutionIdentity, Double> windowWork,
            Map<WorkerExecutionIdentity, Integer> assignedTasks) {
        return work > 0 ? selectScanWorker(tenantId, paths, bindings, work, windowWork)
                : selectForBindings(tenantId, paths, bindings);
    }

    /** Places an exact-capability task inside the original cohort capacity policy. */
    default WorkerInfo selectMatchingCohortWorker(String tenantId, List<String> paths,
            List<OperatorBinding> bindings, long work, Map<WorkerExecutionIdentity, Double> windowWork,
            Map<WorkerExecutionIdentity, Integer> assignedTasks, Predicate<WorkerInfo> requirement) {
        return selectMatching(tenantId, requirement);
    }

    /** Places an exact-capability scan using work already assigned in the window. */
    default WorkerInfo selectMatchingScanWorker(String tenantId, List<String> paths,
            List<OperatorBinding> bindings, long work, Map<WorkerExecutionIdentity, Double> windowWork,
            Predicate<WorkerInfo> requirement) {
        return selectMatching(tenantId, requirement);
    }

    /**
     * Selects a Worker with cache affinity preference for the given split files.
     * Falls back to load-based selection when no worker has cache hits.
     * Default implementation delegates to {@link #select(String)}.
     */
    default WorkerInfo selectWithCacheAffinity(String tenantId, java.util.List<String> splitFilePaths) {
        return select(tenantId);
    }

    /**
     * Selects only from Workers that advertise every exact capability, artifact
     * format and model object in the task bindings.
     */
    default WorkerInfo selectForBindings(
            String tenantId,
            java.util.List<String> splitFilePaths,
            java.util.List<org.pangrova.protocol.v2.OperatorBinding> bindings) {
        WorkerInfo selected = splitFilePaths == null || splitFilePaths.isEmpty()
                ? select(tenantId)
                : selectWithCacheAffinity(tenantId, splitFilePaths);
        if (bindings != null && !bindings.isEmpty()
                && !org.pangrova.scheduler.placement.WorkerCapabilityMatcher.supports(
                        selected.capabilityInventory(), bindings)) {
            throw new org.pangrova.scheduler.api.exception.NoAvailableWorkerException(
                    "Selected Worker does not satisfy the exact task bindings");
        }
        return selected;
    }

    /** Selects a scan target using the work of partitions already placed in this issuance window. */
    default WorkerInfo selectScanWorker(String tenantId, List<String> paths,
            List<org.pangrova.protocol.v2.OperatorBinding> bindings, long scanWork,
            Map<WorkerExecutionIdentity, Double> windowWork) {
        return selectForBindings(tenantId, paths, bindings);
    }

    /**
     * Resolves one SQL model name to a single exact active deployment identity
     * that implements the requested generic capability.
     */
    default org.pangrova.protocol.v2.ModelAvailability resolveExactModel(
            String modelName,
            org.pangrova.protocol.v2.CapabilityRef capability,
            org.pangrova.security.api.identity.UserIdentity user) {
        throw new org.pangrova.scheduler.api.exception.NoAvailableWorkerException(
                "Worker selector cannot resolve exact model deployments");
    }

    /**
     * Selects a Worker excluding the specified worker (e.g., after task failure).
     * Default implementation validates the selected candidate and rejects an excluded Worker.
     */
    default WorkerInfo selectExcluding(String tenantId, String excludeWorkerId) {
        WorkerInfo selected = select(tenantId);
        if (excludeWorkerId != null && excludeWorkerId.equals(selected.workerId())) {
            throw new org.pangrova.scheduler.api.exception.NoAvailableWorkerException(
                    "Selected Worker is explicitly excluded: " + excludeWorkerId);
        }
        return selected;
    }
}
