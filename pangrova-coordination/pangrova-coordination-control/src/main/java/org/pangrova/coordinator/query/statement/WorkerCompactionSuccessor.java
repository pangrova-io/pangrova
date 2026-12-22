package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;

import java.time.Clock;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

/** A fresh authorized request may publish already settled data. It can never dispatch a Worker. */
@Internal
public record WorkerCompactionSuccessor(WorkerCompactionRunHost.Authorities authorities, Duration leaseTtl,
        Clock clock) {
    /** Require a local HA recovery claim, a new table lease and a format-specific publication decision. */
    public Optional<WorkerCompactionRunHost.Outcome> publish(WorkerCompactionRunHost.Target target,
            TableMaintenanceRun admission, WorkerCompactionRunHost.Limits limits, WorkerCompactionRunHost.Policy policy,
            Runnable requireServing) {
        var publisher = policy.successorPublisher(target);
        if (publisher.isEmpty()) return Optional.empty();
        var coordination = authorities.coordination();
        var claim = coordination.requireExecutionAnchor(admission.runId().toString());
        var recorded = WorkerCompactionRunAdmission.reopen(admission);
        if (claim.fencingToken() <= recorded.executionFence()) return Optional.empty();
        var request = recorded.requireSuccessor(admission, target, limits.budget(), claim);
        var leases = authorities.leases();
        var acquired = leases.tryAcquire("table-maintenance:" + admission.tableId(),
                "compaction-recovery:" + claim.fencingToken() + ":" + UUID.randomUUID(), leaseTtl)
                .orElseThrow(() -> new IllegalStateException("Original table maintenance lease is still held"));
        try (var recovery = new MaintenanceLeaseGuard(leases, acquired, leaseTtl)) {
            Runnable checkpoint = () -> {
                requireServing.run();
                recovery.requireHeld();
                if (!claim.expiresAt().isAfter(clock.instant())
                        || !coordination.validateDurableExecutionToken(claim.executionId(), claim.fencingToken())) {
                    throw new IllegalStateException("Compaction successor no longer owns its execution");
                }
                target.requireAuthority().run();
            };
            checkpoint.run();
            var published = publisher.orElseThrow().publish(request, claim, acquired, checkpoint);
            var terminal = authorities.history().confirmedTerminal(admission).orElseThrow();
            if (terminal.state() != MaintenanceRunState.SUCCEEDED) {
                throw new IllegalStateException("Compaction successor requires an exact publication receipt");
            }
            // HA independently confirms the original Worker drains before retiring the execution.
            return Optional.of(new WorkerCompactionRunHost.Outcome(terminal, Optional.of(published), Optional.empty()));
        } finally {
            leases.release(acquired.leaseKey(), acquired.holderId(), acquired.epoch());
        }
    }
}
