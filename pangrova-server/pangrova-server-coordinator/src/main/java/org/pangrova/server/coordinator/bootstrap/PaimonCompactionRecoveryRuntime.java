package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.query.statement.MaintenanceLeaseGuard;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionRecoveryRetirement;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
import org.pangrova.table.ownership.TableControlService;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Semaphore;

/** Private format decision route within the existing bounded HA task-drain owner. */
final class PaimonCompactionRecoveryRuntime implements RecoveredTaskDrainPoll.CompactionRecovery {
    private final HighAvailabilityCoordinationService coordination;
    private final DistributedLease leases;
    private final TableControlMaintenanceService history;
    private final TableControlService tables;
    private final JdbcPaimonCompactionRecoveryRetirement retirement;
    private final PaimonAuthoritativeCatalogFactory factory;
    private final Optional<CoordinatorCompactionDeployment.PreparedRecoveryPolicy> publication;
    private final Duration leaseTtl;
    private final Semaphore concurrent;
    private volatile boolean serving;

    PaimonCompactionRecoveryRuntime(HighAvailabilityCoordinationService coordination, DistributedLease leases,
            TableControlMaintenanceService history, TableControlService tables,
            JdbcPaimonCompactionRecoveryRetirement retirement, PaimonAuthoritativeCatalogFactory factory,
            CoordinatorCompactionDeployment deployment) {
        this.coordination = coordination;
        this.leases = leases;
        this.history = history;
        this.tables = tables;
        this.retirement = retirement;
        this.factory = factory;
        publication = deployment.preparedRecovery();
        leaseTtl = deployment.leaseTtl();
        concurrent = new Semaphore(Math.min(deployment.maxActiveRuns(), RecoveredTaskDrainPoll.MAX_IN_FLIGHT_PAGES));
    }

    void enable() { serving = true; }

    void seal() { serving = false; }

    @Override public boolean owns(ExecutionAnchor claim) {
        return original(claim).isPresent();
    }

    private Optional<TableMaintenanceRun> original(ExecutionAnchor claim) {
        return history.findWorkerCompactionExecution(claim.executionId()).filter(run -> {
            if (!retirement.ownsOriginal(run.runId())) return false;
            if (run.state() == MaintenanceRunState.SUCCEEDED || run.state() == MaintenanceRunState.SKIPPED
                    || unstartedTerminal(run)) return true;
            if (run.state() != MaintenanceRunState.RUNNING) return false;
            String tenant = run.details().get("maintenance_tenant");
            if (tenant == null || tenant.isBlank()) return false;
            // A pre-page original has no physical work and uses existing ordinary HA retirement.
            return history.findWorkerCompactionStatus(run.tableId(), tenant, Optional.of(run.runId()))
                    .flatMap(status -> status.observation().flatMap(observed -> observed.latestPage())).isPresent();
        });
    }

    @Override public RecoveredTaskDrainPoll.CompactionVisit visit(ExecutionAnchor claim) {
        var observed = original(claim);
        if (observed.isEmpty()) return RecoveredTaskDrainPoll.CompactionVisit.OTHER;
        if (!serving) return RecoveredTaskDrainPoll.CompactionVisit.RETRY;
        if (!concurrent.tryAcquire()) return RecoveredTaskDrainPoll.CompactionVisit.RETRY;
        try {
            var run = observed.orElseThrow();
            if (run.state() == MaintenanceRunState.SUCCEEDED || run.state() == MaintenanceRunState.SKIPPED) {
                return retire(claim);
            }
            if (retirement.confirmUnstarted(claim)) return retireConfirmed(claim);
            if (unstartedTerminal(run)) return RecoveredTaskDrainPoll.CompactionVisit.RETRY;
            if (!retirement.hasRetainedPreparation(run.runId())) {
                // Collect only original Worker drain evidence; no new physical work is issued.
                return RecoveredTaskDrainPoll.CompactionVisit.COLLECT_DRAINS;
            }
            if (publication.isEmpty()) {
                // A retained proposal is not a deployment qualification. Preserve it for later recovery.
                defer(claim);
                return RecoveredTaskDrainPoll.CompactionVisit.DEFERRED;
            }
            var table = tables.findById(run.tableId()).filter(record -> record.state() == TableControlState.ACTIVE
                    && record.ownershipMode() == OwnershipMode.MANAGED
                    && history.policyFor(record).allows(run.operation()));
            if (table.isEmpty()) {
                defer(claim);
                return RecoveredTaskDrainPoll.CompactionVisit.DEFERRED;
            }
            var recovery = factory.preparedRecovery(table.orElseThrow(), run, publication.orElseThrow());
            if (recovery.isEmpty()) {
                defer(claim);
                return RecoveredTaskDrainPoll.CompactionVisit.DEFERRED;
            }
            var acquired = leases.tryAcquire("table-maintenance:" + run.tableId(),
                    claim.ownerId() + ":recovery:" + UUID.randomUUID(), leaseTtl);
            if (acquired.isEmpty()) return RecoveredTaskDrainPoll.CompactionVisit.RETRY;
            var lease = acquired.orElseThrow();
            try (var guard = new MaintenanceLeaseGuard(leases, lease, leaseTtl)) {
                guard.requireHeld();
                if (!recovery.orElseThrow().publish(claim, lease)) return RecoveredTaskDrainPoll.CompactionVisit.RETRY;
            } finally {
                // Exact successor lease only; no original owner or format objects are retired here.
                leases.release(lease.leaseKey(), lease.holderId(), lease.epoch());
            }
            return retire(claim);
        } finally {
            concurrent.release();
        }
    }

    private RecoveredTaskDrainPoll.CompactionVisit retire(ExecutionAnchor claim) {
        if (coordination.isQueryRetired(claim.executionId())) return RecoveredTaskDrainPoll.CompactionVisit.RETIRED;
        if (!retirement.confirm(claim)) return RecoveredTaskDrainPoll.CompactionVisit.RETRY;
        return retireConfirmed(claim);
    }

    private static boolean unstartedTerminal(TableMaintenanceRun run) {
        if (run.state() != MaintenanceRunState.FAILED) return false;
        String disposition = run.details().get("compaction_recovery");
        return "RETIRED_BEFORE_FIRST_PAGE".equals(disposition)
                || "RETIRED_BEFORE_FIRST_WORKER".equals(disposition);
    }

    private RecoveredTaskDrainPoll.CompactionVisit retireConfirmed(ExecutionAnchor claim) {
        try {
            if (coordination.releaseDrainedRecoveryClaim(claim, false)
                    || coordination.isQueryRetired(claim.executionId())) {
                return RecoveredTaskDrainPoll.CompactionVisit.RETIRED;
            }
        } catch (RuntimeException uncertain) {
            // Retirement itself may already have committed. This is an observation,
            // not another permission to delete or a substitute for the format proof.
            try {
                if (coordination.isQueryRetired(claim.executionId())) {
                    return RecoveredTaskDrainPoll.CompactionVisit.RETIRED;
                }
            } catch (RuntimeException unavailable) {
                if (unavailable != uncertain) uncertain.addSuppressed(unavailable);
            }
            throw uncertain;
        }
        return RecoveredTaskDrainPoll.CompactionVisit.RETRY;
    }

    @Override public void defer(ExecutionAnchor claim) {
        coordination.yieldExecution(claim);
    }
}
