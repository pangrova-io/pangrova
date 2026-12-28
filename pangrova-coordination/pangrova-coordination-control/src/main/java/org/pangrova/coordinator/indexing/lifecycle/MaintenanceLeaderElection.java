package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.coordinator.maintenance.contract.MaintenanceLeadership;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import org.pangrova.coordination.api.lease.LeaseEntry;

/**
 * Leader election for index maintenance tasks, delegating to
 * the unified {@link DistributedLease} SPI.
 *
 * <p>Uses one generic maintenance-control lease so only one coordinator runs
 * singleton catalog/background state machines at a time. Query scheduling has
 * an independent lifecycle and never inherits this lease.</p>
 */
public final class MaintenanceLeaderElection implements MaintenanceLeadership {

    private static final Logger LOG = LoggerFactory.getLogger(MaintenanceLeaderElection.class);
    private static final Duration LEASE_DURATION = Duration.ofSeconds(30);
    private static final String LEASE_KEY = "maintenance-control";

    private final DistributedLease lease;
    private final java.util.function.Supplier<String> registeredHolder;
    private String coordinatorId;
    private final AtomicReference<LeaseEntry> heldLease;
    private final LongSupplier activeEpoch;

    /**
     * Creates a new election instance. The backend assigns the fencing epoch.
     */
    public MaintenanceLeaderElection(DistributedLease lease, String coordinatorId) {
        this(() -> coordinatorId, lease);
        this.coordinatorId = Objects.requireNonNull(coordinatorId, "coordinatorId must not be null");
    }

    private MaintenanceLeaderElection(java.util.function.Supplier<String> registeredHolder, DistributedLease lease) {
        this.lease = Objects.requireNonNull(lease, "lease");
        this.registeredHolder = Objects.requireNonNull(registeredHolder, "registeredHolder");
        this.heldLease = new AtomicReference<>();
        this.activeEpoch = null;
    }

    private MaintenanceLeaderElection(MaintenanceLeaderElection owner, LongSupplier activeEpoch) {
        this.lease = owner.lease;
        this.registeredHolder = owner::holderId;
        this.heldLease = owner.heldLease;
        this.activeEpoch = Objects.requireNonNull(activeEpoch, "activeEpoch");
    }

    /**
     * Lend the elected term to background work without letting it compete for, replace or release the lease.
     * The listener supplies its original epoch while installed and zero before election or after demotion.
     */
    public MaintenanceLeaderElection forElectedWork(LongSupplier installedTerm) {
        if (this.activeEpoch != null) throw new IllegalStateException("Only the maintenance owner can lend a term");
        return new MaintenanceLeaderElection(this, installedTerm);
    }

    /** Capture one immutable holder on first use after membership admission. */
    public static MaintenanceLeaderElection afterRegistration(DistributedLease lease,
            java.util.function.Supplier<String> registeredHolder) {
        return new MaintenanceLeaderElection(registeredHolder, lease);
    }

    /**
     * Attempts to acquire or renew the maintenance lease.
     *
     * @return true if this coordinator holds the lease after this call
     */
    public boolean tryAcquireOrRenew() {
        return acquireOrRenewEpoch().isPresent();
    }

    /**
     * Acquires or renews the maintenance lease and returns the exact durable epoch.
     *
     * <p>Renewal and release carry the exact backend-issued fencing epoch.
     * Contenders cannot invent a token or preempt an unexpired holder.</p>
     */
    @Override
    public OptionalLong acquireOrRenewEpoch() {
        if (activeEpoch != null) {
            long epoch = activeEpoch.getAsLong();
            return epoch > 0 && renewHeldEpoch(epoch) ? OptionalLong.of(epoch) : OptionalLong.empty();
        }
        String holder = holderId();
        LeaseEntry held = heldLease.get();
        if (held != null && lease.tryRenew(
                LEASE_KEY, holder, held.epoch(), LEASE_DURATION)) {
            LOG.debug("event=lease_renewed coordinator={}", holder);
            return OptionalLong.of(held.epoch());
        }
        if (held != null) {
            heldLease.compareAndSet(held, null);
        }
        var acquired = lease.tryAcquire(LEASE_KEY, holder, LEASE_DURATION);
        if (acquired.isPresent()) {
            LeaseEntry entry = acquired.orElseThrow();
            heldLease.set(entry);
            LOG.info("event=lease_acquired coordinator={} epoch={}",
                    holder, entry.epoch());
            return OptionalLong.of(entry.epoch());
        }
        LOG.debug("event=lease_not_acquired coordinator={}", holder);
        return OptionalLong.empty();
    }

    /** Returns the currently verified epoch without acquiring or renewing leadership. */
    public OptionalLong verifiedHeldEpoch() {
        LeaseEntry held = heldLease.get();
        return held != null && holdsEpoch(held.epoch())
                ? OptionalLong.of(held.epoch()) : OptionalLong.empty();
    }

    /** Renew only this pass's original epoch; never reacquire a replacement on its behalf. */
    public boolean renewHeldEpoch(long epoch) {
        LeaseEntry held = heldLease.get();
        return held != null && held.epoch() == epoch && installed(epoch)
                && lease.tryRenew(LEASE_KEY, held.holderId(), epoch, LEASE_DURATION)
                && heldLease.get() == held && installed(epoch);
    }

    /** Confirms that a captured epoch is still held at a side-effecting boundary. */
    public boolean holdsEpoch(long epoch) {
        LeaseEntry held = heldLease.get();
        return held != null && held.epoch() == epoch && installed(epoch) && lease.currentHolder(LEASE_KEY)
                .filter(current -> current.epoch() == epoch && current.holderId().equals(held.holderId())).isPresent()
                && heldLease.get() == held && installed(epoch);
    }

    private boolean installed(long epoch) {
        return activeEpoch == null || activeEpoch.getAsLong() == epoch;
    }

    /** Returns the configured lease duration. */
    public Duration leaseDuration() {
        return LEASE_DURATION;
    }

    /** The first admitted process remains the only local holder for this election. */
    public synchronized String holderId() {
        if (coordinatorId == null) {
            String id = registeredHolder.get();
            if (id == null || id.isBlank()) throw new IllegalStateException("Missing registered maintenance holder");
            coordinatorId = id;
        }
        return coordinatorId;
    }

    /** Releases leadership during graceful shutdown. */
    public boolean release() {
        if (activeEpoch != null) return false;
        LeaseEntry held = heldLease.getAndSet(null);
        return held != null && lease.release(
                LEASE_KEY, held.holderId(), held.epoch());
    }
}
