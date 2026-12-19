package org.pangrova.table.api.maintenance;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.table.api.enums.MaintenanceOperation;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Optional;
import java.util.UUID;

/**
 * Durable policy and history for controlled-table maintenance.
 *
 * <p>Implementations must not synthesize "allowed" answers. A missing policy is
 * resolved by the caller's table maintenance service, which applies ownership
 * defaults; the store itself only reports what was persisted.</p>
 */
@Internal
public interface TableControlMaintenanceStore {

    Optional<TableMaintenancePolicy> findPolicy(UUID tableId);

    /** Returns only persisted policies for a bounded discovery page. An empty policy is not an absent one. */
    Map<UUID, TableMaintenancePolicy> findPolicies(Set<UUID> tableIds);

    void savePolicy(TableMaintenancePolicy policy);

    /** Inserts a new RUNNING admission; it never replaces a prior run. */
    void createRun(TableMaintenanceRun run);

    /**
     * Atomically applies the transition from the exact original RUNNING admission.
     * APPLIED confirms the proposed terminal receipt was persisted as supplied.
     * REPLAYED returns the existing receipt for equivalent terminal evidence,
     * preserving the original completion instant. A different outcome or
     * admission is a conflict. No retry may change a terminal receipt.
     */
    MaintenanceRunTransition.Settlement applyTerminalTransition(MaintenanceRunTransition transition);

    /** Point read of the original run, never an unrelated latest attempt. */
    Optional<TableMaintenanceRun> findRun(UUID runId);

    /** Finds unresolved Worker compaction independently of newer skipped history. */
    Optional<TableMaintenanceRun> findPendingWorkerCompaction(UUID tableId);

    /**
     * Settles an abandoned original run only when durable execution retirement,
     * expiration of the original lease, and absence of any actual Worker dispatch,
     * output or physical reservation are established together. Immutable metadata
     * planning pages alone are not physical work. Returns empty if evidence is
     * unavailable or actual work commenced.
     * A local store cannot establish this cross-process evidence.
     */
    default Optional<TableMaintenanceRun> recoverUnissuedWorkerCompaction(TableMaintenanceRun original) {
        return Optional.empty();
    }

    /** Latest Worker compaction in the requested table and tenant, not an unscoped history scan. */
    Optional<TableMaintenanceRun> findLatestWorkerCompaction(UUID tableId, String tenant);

    /**
     * Read one original receipt and its available durable execution/page observation.
     * Stores without cross-process authority must leave physical progress unavailable.
     */
    default Optional<WorkerCompactionStatus> findWorkerCompactionStatus(
            UUID tableId, String tenant, Optional<UUID> runId) {
        var observed = runId.isPresent() ? findRun(runId.orElseThrow()) : findLatestWorkerCompaction(tableId, tenant);
        return observed.filter(run -> run.tableId().equals(tableId) && run.isWorkerCompaction()
                        && tenant.equals(run.details().get("maintenance_tenant")))
                .map(run -> new WorkerCompactionStatus(run, Optional.empty()));
    }

    /** Exact page evidence for recovery routing only; it cannot authorize publication or retirement. */
    default boolean hasWorkerCompactionPage(UUID tableId, String tenant, UUID runId) {
        return findWorkerCompactionStatus(tableId, tenant, Optional.of(runId))
                .flatMap(status -> status.observation().flatMap(WorkerCompactionStatus.Observation::latestPage))
                .isPresent();
    }

    Optional<TableMaintenanceRun> findLatestRun(UUID tableId, MaintenanceOperation operation);

    /**
     * Finds the newest actual terminal completion time independently per requested
     * operation. Running attempts and other operation histories cannot hide it.
     * Missing entries mean no terminal attempt for that exact operation.
     */
    Map<MaintenanceOperation, Instant> latestTerminalAttempts(UUID tableId, Set<MaintenanceOperation> operations);

    List<TableMaintenanceRun> listRuns(UUID tableId, int limit);
}
