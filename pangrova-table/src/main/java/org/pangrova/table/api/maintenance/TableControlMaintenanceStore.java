package org.pangrova.table.api.maintenance;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.table.api.enums.MaintenanceOperation;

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
     * expiration of the original lease, and absence of any issued compaction page
     * are established together. Returns empty if evidence is unavailable or work commenced.
     * A local store cannot establish this cross-process evidence.
     */
    default Optional<TableMaintenanceRun> recoverUnissuedWorkerCompaction(TableMaintenanceRun original) {
        return Optional.empty();
    }

    /** Latest Worker compaction in the requested table and tenant, not an unscoped history scan. */
    Optional<TableMaintenanceRun> findLatestWorkerCompaction(UUID tableId, String tenant);

    Optional<TableMaintenanceRun> findLatestRun(UUID tableId, MaintenanceOperation operation);

    List<TableMaintenanceRun> listRuns(UUID tableId, int limit);
}
