package org.pangrova.coordinator.coordination;

import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.execution.api.ownership.ExecutionProcess;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Lease-based leader election using the unified {@link DistributedLease} SPI.
 *
 * <p>Uses a fixed lease key {@code "coordinator_leader"}. The lease backend
 * is the sole issuer of fencing epochs.</p>
 */
public final class LeaseBackedLeaderElection {

    private static final String LEASE_KEY = "coordinator_leader";
    private final DistributedLease lease;

    private final ExecutionProcess process;

    public LeaseBackedLeaderElection(DistributedLease lease) {
        this(lease, null);
    }

    private LeaseBackedLeaderElection(DistributedLease lease, ExecutionProcess process) {
        this.lease = Objects.requireNonNull(lease, "lease");
        this.process = process;
    }

    LeaseBackedLeaderElection forProcess(ExecutionProcess owner) {
        if (process != null) throw new IllegalStateException("Control process already selected");
        return new LeaseBackedLeaderElection(lease, Objects.requireNonNull(owner, "owner"));
    }

    private Optional<String> holder(String coordinatorId) {
        Objects.requireNonNull(coordinatorId, "coordinatorId");
        if (process == null) {
            // An opaque process holder must never be accepted as a caller's raw logical name.
            return ExecutionProcess.fromLeaseHolder(coordinatorId).isPresent()
                    ? Optional.empty() : Optional.of(coordinatorId);
        }
        return process.ownerId().equals(coordinatorId) ? Optional.of(process.leaseHolderId()) : Optional.empty();
    }

    /** Acquires only the logical candidate's selected physical identity. */
    public Optional<LeaseEntry> tryAcquire(String candidateId, long leaseDurationMs) {
        var expected = holder(candidateId);
        if (expected.isEmpty()) return Optional.empty();
        var granted = lease.tryAcquire(LEASE_KEY, expected.orElseThrow(), Duration.ofMillis(leaseDurationMs));
        if (granted.isPresent() && (!LEASE_KEY.equals(granted.orElseThrow().leaseKey())
                || !expected.orElseThrow().equals(granted.orElseThrow().holderId()))) {
            throw new IllegalStateException("Unexpected control lease grant");
        }
        return granted;
    }

    /** Renews only the exact selected holder and acquired epoch. */
    public boolean tryRenew(String leaderId, long epoch, long leaseDurationMs) {
        return holder(leaderId).filter(id -> lease.tryRenew(
                LEASE_KEY, id, epoch, Duration.ofMillis(leaseDurationMs))).isPresent();
    }

    /** Releases only the exact selected holder and acquired epoch. */
    public boolean release(String leaderId, long epoch) {
        return holder(leaderId).filter(id -> lease.release(LEASE_KEY, id, epoch)).isPresent();
    }

    /** Observes the logical owner in this election's authority domain. */
    public Optional<String> currentLeader() {
        return currentLeaderEntry().map(entry -> process == null ? entry.holderId()
                : ExecutionProcess.fromLeaseHolder(entry.holderId()).orElseThrow().ownerId());
    }

    /** Returns the backend grant, including the exact physical holder and epoch. */
    public Optional<LeaseEntry> currentLeaderEntry() {
        return lease.currentHolder(LEASE_KEY).filter(entry ->
                ExecutionProcess.fromLeaseHolder(entry.holderId()).isPresent() == (process != null));
    }
}
