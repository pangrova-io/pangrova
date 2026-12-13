package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.query.statement.MaintenanceLeaseGuard;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.catalog.postgresql.enums.PaimonCompactionPreparationPhase;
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
import java.util.function.Supplier;
import org.pangrova.server.coordinator.bootstrap.enums.CompactionVisit;

/** Private format decision route within the existing bounded HA task-drain owner. */
final class PaimonCompactionRecoveryRuntime implements RecoveredTaskDrainPoll.CompactionRecovery {
    private final HighAvailabilityCoordinationService coordination;
    private final DistributedLease leases;
    private final TableControlMaintenanceService history;
    private final TableControlService tables;
    private final JdbcPaimonCompactionRecoveryRetirement retirement;
    private final Optional<PaimonAuthoritativeCatalogFactory> factory;
    private final Optional<CoordinatorCompactionDeployment.PreparedRecoveryPolicy> publication;
    private final Duration leaseTtl;
    private final Semaphore concurrent;
    private volatile boolean serving;

    PaimonCompactionRecoveryRuntime(HighAvailabilityCoordinationService coordination, DistributedLease leases,
            TableControlMaintenanceService history, TableControlService tables,
            JdbcPaimonCompactionRecoveryRetirement retirement, Optional<PaimonAuthoritativeCatalogFactory> factory,
            CoordinatorCompactionDeployment deployment) {
        this.coordination = coordination;
        this.leases = leases;
        this.history = history;
        this.tables = tables;
        this.retirement = retirement;
        this.factory = java.util.Objects.requireNonNull(factory);
        if (factory.isEmpty() && deployment.preparedRecovery().isPresent()) {
            throw new IllegalStateException("No authoritative Paimon catalog recovery owner");
        }
        publication = deployment.preparedRecovery();
        leaseTtl = deployment.leaseTtl();
        concurrent = new Semaphore(Math.min(deployment.maxActiveRuns(), RecoveredTaskDrainPoll.MAX_IN_FLIGHT_PAGES));
    }

    void enable() { serving = true; }

    void seal() { serving = false; }

    /** Checks the idle-claim handoff without running its recovery decision. */
    boolean owns(ExecutionAnchor claim) {
        return original(claim).isPresent();
    }

    private Optional<TableMaintenanceRun> original(ExecutionAnchor claim) {
        return history.findWorkerCompactionExecution(claim.executionId()).filter(run -> {
            if (!retirement.ownsOriginal(run.runId())) return false;
            if (run.state() == MaintenanceRunState.SUCCEEDED || run.state() == MaintenanceRunState.SKIPPED
                    || unstartedTerminal(run) || abandonedPreparation(run)) return true;
            if (run.state() != MaintenanceRunState.RUNNING) return false;
            String tenant = run.details().get("maintenance_tenant");
            if (tenant == null || tenant.isBlank()) return false;
            // A pre-page original has no physical work and uses existing ordinary HA retirement.
            return history.hasWorkerCompactionPage(run.tableId(), tenant, run.runId());
        });
    }

    @Override public CompactionVisit visit(ExecutionAnchor claim) {
        var observed = original(claim);
        if (observed.isEmpty()) return CompactionVisit.OTHER;
        if (!serving) return CompactionVisit.RETRY;
        if (!concurrent.tryAcquire()) return CompactionVisit.RETRY;
        try {
            return visitOwned(claim, observed.orElseThrow());
        } finally {
            concurrent.release();
        }
    }

    private CompactionVisit visitOwned(ExecutionAnchor claim, TableMaintenanceRun run) {
        if (run.state() == MaintenanceRunState.SUCCEEDED || run.state() == MaintenanceRunState.SKIPPED) {
            return retire(claim);
        }
        // V323 commits the terminal decision and the exact anchor's drain state together.
        // If retirement was interrupted after that commit, finish the confirmed handoff
        // without acquiring another table lease. A replacement claim resets the drain state
        // and the existing durable retirement call then declines, requiring full reproof.
        if (resumeConfirmedAbandonedRetirement(run, () -> retireConfirmed(claim))) {
            return CompactionVisit.RETIRED;
        }
        if (retirement.confirmUnstarted(claim)) return retireConfirmed(claim);
        if (unstartedTerminal(run)) return CompactionVisit.RETRY;
        var phase = retirement.observePreparation(run.runId());
        if (phase == PaimonCompactionPreparationPhase.PENDING) {
            // Collect only original Worker drain evidence; no new physical work is issued.
            return CompactionVisit.COLLECT_DRAINS;
        }
        if (publication.isEmpty()) {
            // A retained proposal is not a deployment qualification. Preserve it for later recovery.
            defer(claim);
            return CompactionVisit.DEFERRED;
        }
        var table = tables.findById(run.tableId()).filter(record -> record.state() == TableControlState.ACTIVE
                && record.ownershipMode() == OwnershipMode.MANAGED
                && history.policyFor(record).allows(run.operation()));
        if (table.isEmpty()) {
            defer(claim);
            return CompactionVisit.DEFERRED;
        }
        var owner = factory.orElseThrow();
        var target = table.orElseThrow();
        var qualification = publication.orElseThrow();
        var recovery = phase == PaimonCompactionPreparationPhase.UNTOUCHED
                ? owner.metadataPreparationRecovery(target, run, qualification)
                : owner.preparedRecovery(target, run, qualification);
        if (recovery.isEmpty()) {
            defer(claim);
            return CompactionVisit.DEFERRED;
        }
        return recoverPublication(claim, run, recovery.orElseThrow(),
                phase == PaimonCompactionPreparationPhase.ABANDONED_START);
    }

    private CompactionVisit recoverPublication(ExecutionAnchor claim, TableMaintenanceRun run,
            PaimonAuthoritativeCatalogFactory.PreparedRecovery recovery, boolean abandonedStart) {
        var acquired = leases.tryAcquire("table-maintenance:" + run.tableId(),
                claim.ownerId() + ":recovery:" + UUID.randomUUID(), leaseTtl);
        if (acquired.isEmpty()) return CompactionVisit.RETRY;
        var lease = acquired.orElseThrow();
        try (var guard = new MaintenanceLeaseGuard(leases, lease, leaseTtl)) {
            guard.requireHeld();
            if (abandonedStart) {
                // An original metadata start is one shot. Confirm only an independently
                // drained, never submitted preparation; keep uncertainty retained.
                if (!retirement.confirmAbandonedPreparation(claim, lease.holderId(), lease.epoch())) {
                    return CompactionVisit.COLLECT_DRAINS;
                }
            } else if (!recovery.publish(claim, lease, guard::requireHeld)) {
                return CompactionVisit.RETRY;
            }
        } finally {
            // Exact successor lease only; no original owner or format objects are retired here.
            leases.release(lease.leaseKey(), lease.holderId(), lease.epoch());
        }
        return abandonedStart ? retireConfirmed(claim) : retire(claim);
    }

    private CompactionVisit retire(ExecutionAnchor claim) {
        if (coordination.isQueryRetired(claim.executionId())) return CompactionVisit.RETIRED;
        if (!retirement.confirm(claim)) return CompactionVisit.RETRY;
        return retireConfirmed(claim);
    }

    private static boolean unstartedTerminal(TableMaintenanceRun run) {
        if (run.state() != MaintenanceRunState.FAILED) return false;
        String disposition = run.details().get("compaction_recovery");
        return "RETIRED_BEFORE_FIRST_PAGE".equals(disposition)
                || "RETIRED_BEFORE_FIRST_WORKER".equals(disposition);
    }

    private static boolean abandonedPreparation(TableMaintenanceRun run) {
        return run.state() == MaintenanceRunState.FAILED
                && "RETIRED_BEFORE_METADATA_SUBMISSION".equals(run.details().get("compaction_recovery"));
    }

    static boolean resumeConfirmedAbandonedRetirement(TableMaintenanceRun run,
            Supplier<CompactionVisit> retireConfirmed) {
        return abandonedPreparation(run) && retireConfirmed.get() == CompactionVisit.RETIRED;
    }

    private CompactionVisit retireConfirmed(ExecutionAnchor claim) {
        try {
            if (coordination.releaseDrainedRecoveryClaim(claim, false)
                    || coordination.isQueryRetired(claim.executionId())) {
                return CompactionVisit.RETIRED;
            }
        } catch (RuntimeException uncertain) {
            // Retirement itself may already have committed. This is an observation,
            // not another permission to delete or a substitute for the format proof.
            try {
                if (coordination.isQueryRetired(claim.executionId())) {
                    return CompactionVisit.RETIRED;
                }
            } catch (RuntimeException unavailable) {
                if (unavailable != uncertain) uncertain.addSuppressed(unavailable);
            }
            throw uncertain;
        }
        return CompactionVisit.RETRY;
    }

    @Override public void defer(ExecutionAnchor claim) {
        coordination.yieldExecution(claim);
    }
}
