package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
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
        target.requireAuthority().run();
        try (var active = authorities.publication().apply(admission)) {
            return publishClaimed(target, admission, limits, publisher.orElseThrow(), requireServing, active.anchor());
        }
    }

    private Optional<WorkerCompactionRunHost.Outcome> publishClaimed(WorkerCompactionRunHost.Target target,
            TableMaintenanceRun admission, WorkerCompactionRunHost.Limits limits,
            WorkerCompactionRunHost.SuccessorPublisher publisher, Runnable requireServing,
            ExecutionAnchor claim) {
        var coordination = authorities.coordination();
        var recorded = WorkerCompactionRunAdmission.reopen(admission);
        if (claim.fencingToken() <= recorded.executionFence()) return Optional.empty();
        var request = recorded.requireSuccessor(admission, target, limits.budget(), claim);
        var leases = authorities.leases();
        var acquired = leases.tryAcquire("table-maintenance:" + admission.tableId(),
                claim.ownerId() + ":" + tableAttempt(claim), leaseTtl)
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
            var published = publisher.publish(request, claim, acquired, checkpoint);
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

    /** Meta compares the acquired table attempt with this exact recovery token at apply. */
    public static UUID tableAttempt(ExecutionAnchor claim) {
        var digest = Sha256Digests.sha256();
        digest.update("PANGROVA-ICEBERG-RECOVERY-V1\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        var execution = UUID.fromString(claim.executionId());
        var bytes = java.nio.ByteBuffer.allocate(24).putLong(execution.getMostSignificantBits())
                .putLong(execution.getLeastSignificantBits()).putLong(claim.fencingToken());
        var proof = java.nio.ByteBuffer.wrap(digest.digest(bytes.array()));
        return new UUID(proof.getLong(), proof.getLong());
    }
}
