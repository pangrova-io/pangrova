package org.pangrova.coordinator.coordination;

import java.util.function.Predicate;
import java.util.Objects;
import java.util.Optional;
import java.util.List;
import java.util.UUID;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.observability.api.metrics.LongCounter;
import org.pangrova.observability.api.metrics.MetricAttributes;
import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.persistence.coordination.api.membership.CoordinatorRegistry;
import org.pangrova.coordination.api.enums.CoordinatorRole;
import org.pangrova.coordination.api.membership.CoordinatorSnapshot;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.execution.api.ownership.ExecutionProcess;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Cluster-control coordination and local query ownership.
 *
 * <p>Control leadership governs reconciliation and recovery, not query admission.
 * Every healthy Coordinator dispatches independently using backend-issued terms.
 * Data rows, vectors, candidates and result fusion never enter this service.</p>
 * <p>Durable query anchors bind the process incarnation and takeover fencing token,
 * independently of singleton control leadership. Atomic state and the thread-safe
 * ownership registry govern local concurrency; the lease backend governs the cluster.</p>
 */
@ThreadSafe
public class HighAvailabilityCoordinationService implements LocalExecutionOwnership, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(HighAvailabilityCoordinationService.class);
    private static final MetricAttributes LOCAL_RETIREMENT = MetricAttributes.of("path", "local");
    private static final MetricAttributes RECOVERED_RETIREMENT = MetricAttributes.of("path", "recovery");

    /** Immutable HA configuration. */
    public record CoordinationConfig(long leaseTimeoutMs, long heartbeatIntervalMs,
                                     int maxQueryOwnershipEntries) {
        /** Default upper bound on tracked query-ownership entries (A-OWN-01). */
        public static final int DEFAULT_MAX_QUERY_OWNERSHIP_ENTRIES = 100_000;
        private static final long DEFAULT_LEASE_TIMEOUT_MS = 30_000;
        private static final long DEFAULT_HEARTBEAT_INTERVAL_MS = 10_000;

        public CoordinationConfig {
            if (leaseTimeoutMs <= 0) {
                throw new IllegalArgumentException("leaseTimeoutMs must be positive");
            }
            if (heartbeatIntervalMs <= 0) {
                throw new IllegalArgumentException("heartbeatIntervalMs must be positive");
            }
            if (heartbeatIntervalMs >= leaseTimeoutMs) {
                throw new IllegalArgumentException("heartbeatIntervalMs must be less than leaseTimeoutMs");
            }
            if (maxQueryOwnershipEntries <= 0) {
                throw new IllegalArgumentException("maxQueryOwnershipEntries must be positive");
            }
        }

        /** Creates the standard configuration with the default ownership cap. */
        public CoordinationConfig(long leaseTimeoutMs, long heartbeatIntervalMs) {
            this(leaseTimeoutMs, heartbeatIntervalMs, DEFAULT_MAX_QUERY_OWNERSHIP_ENTRIES);
        }

        public static CoordinationConfig defaults() {
            return new CoordinationConfig(DEFAULT_LEASE_TIMEOUT_MS, DEFAULT_HEARTBEAT_INTERVAL_MS);
        }
    }

    private final CoordinationConfig config;
    private volatile LeaseBackedLeaderElection leaseElection;
    private final AtomicReference<CoordinatorRole> role = new AtomicReference<>(CoordinatorRole.STOPPED);
    private final AtomicLong epoch = new AtomicLong(0);
    private final AtomicReference<LeaseEntry> localLease = new AtomicReference<>();
    private final QueryOwnershipRegistry ownership;
    private final LongCounter queryRetirements;
    private final AtomicBoolean retirementMetricFailed = new AtomicBoolean();

    private final AtomicReference<Consumer<String>> failoverCallback = new AtomicReference<>();
    private final AtomicReference<Runnable> demotionCallback = new AtomicReference<>();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicReference<String> localNodeId = new AtomicReference<>();
    private final AtomicReference<String> localIncarnation = new AtomicReference<>();
    private final AtomicReference<String> knownLeaderId = new AtomicReference<>();
    private volatile ElectionScheduler electionScheduler;
    private final boolean externalMembership;
    private volatile CoordinatorRegistryClient registryClient;
    private volatile Function<ExecutionProcess, Optional<LeaderRegistration>> externalLeaderLookup;
    private volatile CoordinatorExecutionAuthority processAuthority;
    @javax.annotation.concurrent.GuardedBy("this")
    private boolean electionStarted;
    @javax.annotation.concurrent.GuardedBy("this")
    private boolean controlStopped;

    public HighAvailabilityCoordinationService(DistributedLease lease, ExecutionAnchorStore anchors) {
        this(lease, CoordinationConfig.defaults(), anchors);
    }

    /** Creates coordination with explicit bounded query ownership and heartbeat configuration. */
    public HighAvailabilityCoordinationService(DistributedLease lease, CoordinationConfig config,
            ExecutionAnchorStore anchors) {
        this(lease, config, anchors, null);
    }

    /** Creates coordination with a counter for acknowledged durable query retirements. */
    public HighAvailabilityCoordinationService(DistributedLease lease, CoordinationConfig config,
            ExecutionAnchorStore anchors, MetricsProvider metrics) {
        this(config, anchors, metrics, new LeaseBackedLeaderElection(
                Objects.requireNonNull(lease, "lease must not be null")), false);
    }

    /**
     * Opens query ownership under the external process registration. A selected
     * control lease still fences recovery but never installs a second membership.
     * @param authority durable execution grants for this exact coordinator process
     * @param controlLease control election backend, absent for a dedicated query host
     * @param metrics optional retirement counters
     * @return coordination with membership owned by the external process authority
     */
    public static HighAvailabilityCoordinationService withExternalMembership(CoordinatorExecutionAuthority authority,
            Optional<DistributedLease> controlLease, MetricsProvider metrics) {
        Objects.requireNonNull(authority, "authority");
        var service = new HighAvailabilityCoordinationService(CoordinationConfig.defaults(), authority.backend(),
                metrics, controlLease.map(LeaseBackedLeaderElection::new).orElse(null), true);
        service.bindExecutionAuthority(authority);
        return service;
    }

    private HighAvailabilityCoordinationService(CoordinationConfig config, ExecutionAnchorStore anchors,
            MetricsProvider metrics, LeaseBackedLeaderElection election, boolean externalMembership) {
        this.externalMembership = externalMembership;
        this.leaseElection = election;
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.ownership = new QueryOwnershipRegistry(
                this.config.maxQueryOwnershipEntries(),
                Duration.ofMillis(this.config.leaseTimeoutMs()),
                Objects.requireNonNull(anchors, "execution anchor store must be selected explicitly"));
        queryRetirements = metrics == null ? null : metrics.createCounter(
                "pangrova.coordinator.queries.terminal_cleanup.durable_retirements",
                "Committed durable query retirements acknowledged by the execution store", "queries");
    }

    /** Uses the process-wide backend/incarnation binding without adding a second ownership authority. */
    public synchronized void bindExecutionAuthority(CoordinatorExecutionAuthority authority) {
        Objects.requireNonNull(authority, "authority");
        if (running.get() || electionStarted) {
            throw new IllegalStateException("execution authority must be bound before HA starts");
        }
        if (processAuthority != null) {
            throw new IllegalStateException("Execution authority is already bound");
        }
        var election = leaseElection;
        if (election != null) {
            election = election.forProcess(new ExecutionProcess(authority.coordinatorId(), authority.incarnation()));
        }
        ownership.bindLeaseDuration(authority.backend(), authority.leaseDuration());
        authority.bindQueryOwnership(ownership);
        localIncarnation.set(authority.incarnation());
        processAuthority = authority;
        leaseElection = election;
    }

    /** Configures registry self-registration, heartbeats, role updates and shutdown. */
    public synchronized void setCoordinatorRegistry(CoordinatorRegistry registry, String host, int httpPort) {
        if (externalMembership) throw new IllegalStateException("Query membership is externally managed");
        if (registryClient != null || running.get() || electionStarted || localNodeId.get() != null) {
            throw new IllegalStateException("Coordinator registration must be selected once before HA starts");
        }
        registryClient = new CoordinatorRegistryClient(registry, host, httpPort);
    }

    /** An observed endpoint whose authority must still be live after the control term is re-read. */
    @FunctionalInterface
    public interface LeaderRegistration {
        /** Confirms the registration under the independently validated control epoch. */
        Optional<CoordinatorSnapshot> confirm(long epoch);
    }

    /** Selects read-only process lookup for externally registered peers with a control lease. */
    public synchronized void setExternalLeaderLookup(
            Function<ExecutionProcess, Optional<LeaderRegistration>> lookup) {
        if (!externalMembership || processAuthority == null || leaseElection == null
                || externalLeaderLookup != null || running.get() || electionStarted || localNodeId.get() != null) {
            throw new IllegalStateException("External leader lookup requires a bound control process before HA starts");
        }
        externalLeaderLookup = Objects.requireNonNull(lookup, "lookup");
    }

    /** Returns an observed redirect destination only while the selected term remains current. */
    public Optional<CoordinatorSnapshot> currentLeaderRegistration() {
        var selected = registryClient;
        var lookup = externalLeaderLookup;
        var election = leaseElection;
        if (election == null || (selected == null && lookup == null)) return Optional.empty();
        var before = election.currentLeaderEntry();
        if (before.isEmpty()) return Optional.empty();
        var lease = before.orElseThrow();
        var process = ExecutionProcess.fromLeaseHolder(lease.holderId());
        var ownerId = process.map(ExecutionProcess::ownerId).orElse(lease.holderId());
        Optional<LeaderRegistration> observed = selected == null
                ? process.flatMap(lookup)
                : selected.observe(ownerId, lease.epoch());
        if (observed.isEmpty()) return Optional.empty();
        // A process can release and reacquire the lease while the registration read is in flight.
        return election.currentLeaderEntry()
                .filter(current -> current.holderId().equals(lease.holderId()) && current.epoch() == lease.epoch())
                .flatMap(current -> observed.orElseThrow().confirm(current.epoch()))
                .filter(member -> CoordinatorRole.LEADER.name().equals(member.role()))
                .filter(member -> ownerId.equals(member.coordinatorId()) && lease.epoch() == member.epoch())
                .filter(member -> process.isEmpty()
                        || process.orElseThrow().incarnation().equals(member.incarnation()));
    }

    private synchronized LeaseBackedLeaderElection beginElection() {
        if (controlStopped) return null;
        electionStarted = true;
        return leaseElection;
    }

    private boolean registered(String coordinatorId, LeaseEntry held) {
        var selected = registryClient;
        if (selected == null) return true;
        if (!running.get() || !coordinatorId.equals(localNodeId.get())) return false;
        return selected.registry().getCoordinator(coordinatorId)
                .filter(member -> coordinatorId.equals(member.coordinatorId())
                        && requireLocalIncarnation().equals(member.incarnation()))
                .filter(member -> held == null || member.epoch() == held.epoch()
                        && CoordinatorRole.LEADER.name().equals(member.role())).isPresent();
    }

    /** Acquires the singleton control term independently of query ownership. */
    public boolean tryBecomeLeader(String coordinatorId) {
        Objects.requireNonNull(coordinatorId, "coordinatorId must not be null");
        var election = beginElection();
        if (election == null || !registered(coordinatorId, localLease.get())) return false;
        Optional<LeaseEntry> acquired = election.tryAcquire(coordinatorId, config.leaseTimeoutMs());
        if (acquired.isEmpty()) {
            LOG.debug("event=leader_election_rejected candidate={}", coordinatorId);
            return false;
        }
        // Reentrant acquisition preserves the old deadline. Confirm a full term for
        // this exact holder before publishing leadership or activating singleton work.
        var grant = acquired.orElseThrow();
        if (!election.tryRenew(coordinatorId, grant.epoch(), config.leaseTimeoutMs())) {
            LOG.info("event=leader_grant_expired candidate={} epoch={}", coordinatorId, grant.epoch());
            return false;
        }
        try {
            onLeaderAcquired(coordinatorId, grant);
            return true;
        } catch (RuntimeException | Error failure) {
            // The grant is real even if publishing its role failed. Seal local leadership first.
            try {
                stepDown(coordinatorId);
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void onLeaderAcquired(String coordinatorId, LeaseEntry acquired) {
        localLease.set(acquired);
        epoch.set(acquired.epoch());
        if (registryClient != null && !registryClient.registry().updateRole(
                coordinatorId, requireLocalIncarnation(), CoordinatorRole.LEADER, acquired.epoch())) {
            throw new IllegalStateException("Coordinator registration lost before promotion");
        }
        String previousLeader = knownLeaderId.getAndSet(coordinatorId);
        role.set(CoordinatorRole.LEADER);
        localNodeId.set(coordinatorId);
        // G-HA-05 fix: fire failover on ANY new leader acquisition
        // (first-time, standby promotion, leader switchover) except same-leader re-acquire.
        if (!coordinatorId.equals(previousLeader)) {
            LOG.info("event=leader_failover newLeader={} previousLeader={} epoch={}",
                    coordinatorId, previousLeader, epoch.get());
            notifyFailover(coordinatorId);
        } else {
            LOG.info("event=leader_reacquire leader={} leaseTimeoutMs={}",
                    coordinatorId, config.leaseTimeoutMs());
        }
    }

    /** Renews only the current local control term. */
    public boolean renewLease(String coordinatorId) {
        Objects.requireNonNull(coordinatorId, "coordinatorId must not be null");
        LeaseEntry held = localLease.get();
        return held != null && coordinatorId.equals(localNodeId.get()) && registered(coordinatorId, held)
                && leaseElection.tryRenew(coordinatorId, held.epoch(), config.leaseTimeoutMs());
    }
    /** Relinquishes control leadership without releasing active-active query ownership. */
    public boolean stepDown(String coordinatorId) {
        Objects.requireNonNull(coordinatorId, "coordinatorId must not be null");
        LeaseEntry held = localLease.get();
        if (held == null || !coordinatorId.equals(localNodeId.get())
                || !localLease.compareAndSet(held, null)) return false;
        role.set(CoordinatorRole.STANDBY);
        knownLeaderId.set(null);
        Throwable failure = cleanup(null, this::notifyDemotion);
        boolean released = false;
        try {
            released = leaseElection.release(coordinatorId, held.epoch());
        } catch (RuntimeException | Error releaseFailure) {
            if (failure == null) {
                failure = releaseFailure;
            } else if (failure != releaseFailure) {
                failure.addSuppressed(releaseFailure);
            }
        }
        failure = cleanup(failure, () -> publishStandby(coordinatorId, held.epoch()));
        if (failure instanceof RuntimeException runtime) throw runtime;
        if (failure instanceof Error error) throw error;
        LOG.info("event=leader_step_down leader={} epoch={} released={}", coordinatorId, epoch.get(), released);
        return released;
    }

    /**
     * Acquires a durable execution anchor for a query. The returned ownership is
     * independent from the singleton cluster-control term.
     */
    public boolean acquireQueryOwnership(String queryId, String coordinatorId) {
        Objects.requireNonNull(queryId, "queryId must not be null");
        Objects.requireNonNull(coordinatorId, "coordinatorId must not be null");
        CoordinatorExecutionAuthority authority = processAuthority;
        if (authority != null && !authority.coordinatorId().equals(coordinatorId)) {
            return false;
        }
        return ownership.acquire(queryId, coordinatorId, requireLocalIncarnation());
    }

    /** Fresh standalone operation grant from the already bound durable process authority, never the query cache. */
    @org.pangrova.common.api.annotation.Internal
    public Optional<FreshExecutionLease> acquireFreshExecution(String executionId, String coordinatorId,
            Duration duration) {
        var authority = processAuthority;
        if (authority == null || !authority.coordinatorId().equals(coordinatorId)
                || !authority.incarnation().equals(requireLocalIncarnation())) {
            throw new IllegalStateException("Fresh execution requires the exact bound process authority");
        }
        return authority.acquireNew(executionId, duration).map(anchor -> new FreshExecutionLease(authority, anchor));
    }

    /** Only releases the exact fresh grant produced above; cannot be constructed from an arbitrary cached anchor. */
    @org.pangrova.common.api.annotation.Internal
    public static final class FreshExecutionLease implements AutoCloseable {
        private final CoordinatorExecutionAuthority authority;
        private final ExecutionAnchor anchor;
        private final AtomicBoolean closeStarted = new AtomicBoolean();

        private FreshExecutionLease(CoordinatorExecutionAuthority authority, ExecutionAnchor anchor) {
            this.authority = authority;
            this.anchor = anchor;
        }

        public ExecutionAnchor anchor() { return anchor; }

        /** A terminal Stage owns its GC decision; only its exact non-query lease can be reused. */
        public void yieldStageParent(java.util.UUID importId) {
            if (!anchor.executionId().equals("stage-import:" + Objects.requireNonNull(importId))) {
                throw new IllegalArgumentException("Not the original reusable Stage parent");
            }
            if (closeStarted.compareAndSet(false, true) && !authority.yield(anchor)) {
                throw new IllegalStateException("Original Stage lease could not be yielded");
            }
        }

        @Override public void close() {
            if (closeStarted.compareAndSet(false, true)) {
                // One exact release attempt, never automatic retry or a new acquisition after an unknown result.
                authority.release(anchor);
            }
        }
    }

    /** Acquires a query grant carrying the catalog revision observed by the backend. */
    public Optional<org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore.QueryAcquisition>
            acquireQueryOwnership(String queryId, String coordinatorId, String tenantId) {
        return acquireQueryOwnership(queryId, coordinatorId, tenantId, java.util.OptionalInt.empty());
    }

    /** Acquires a query grant, reserving a durable tenant slot when a capacity is supplied. */
    public Optional<org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore.QueryAcquisition>
            acquireQueryOwnership(String queryId, String coordinatorId, String tenantId,
                    java.util.OptionalInt capacity) {
        Objects.requireNonNull(queryId, "queryId");
        Objects.requireNonNull(coordinatorId, "coordinatorId");
        Objects.requireNonNull(tenantId, "tenantId");
        CoordinatorExecutionAuthority authority = processAuthority;
        if (authority != null && !authority.coordinatorId().equals(coordinatorId)) {
            return Optional.empty();
        }
        return ownership.acquire(queryId, coordinatorId, requireLocalIncarnation(), tenantId, capacity, null);
    }

    /** Acquires a distinct read grant under the original tenant reservation, never through a cached grant. */
    public Optional<ExecutionAnchorStore.QueryAcquisition> acquireQualityRead(
            String queryId, String tenantId, ExecutionAnchor parent) {
        Objects.requireNonNull(parent, "parent");
        var authority = processAuthority;
        if (authority == null || !authority.coordinatorId().equals(parent.ownerId())) {
            return Optional.empty();
        }
        return ownership.acquire(queryId, authority.coordinatorId(), requireLocalIncarnation(), tenantId,
                java.util.OptionalInt.empty(), parent);
    }

    /** Completes only a query fenced to this exact local process. */
    public boolean releaseQueryOwnership(String queryId, String coordinatorId) {
        Objects.requireNonNull(queryId, "queryId must not be null");
        Objects.requireNonNull(coordinatorId, "coordinatorId must not be null");
        return ownership.release(
                queryId, coordinatorId, requireLocalIncarnation());
    }

    /** Checks for any live leader. Use {@link #isLeader(String)} to confirm local ownership. */
    public boolean hasActiveLeader() {
        return leaseElection != null && leaseElection.currentLeader().isPresent();
    }

    /** Confirms this process still holds its own registered term on the lease backend. */
    public boolean isLeader(String coordinatorId) {
        return localLeaderEpoch(coordinatorId) > 0;
    }

    /** Returns the confirmed local control epoch or zero. A peer's term cannot authorize this writer. */
    public long localLeaderEpoch(String coordinatorId) {
        var held = localLease.get();
        if (held == null || role.get() != CoordinatorRole.LEADER || !coordinatorId.equals(localNodeId.get())
                || !registered(coordinatorId, held)) return 0;
        boolean current = leaseElection.currentLeaderEntry()
                .filter(live -> live.holderId().equals(held.holderId()) && live.epoch() == held.epoch())
                .isPresent();
        return current && localLease.get() == held && role.get() == CoordinatorRole.LEADER ? held.epoch() : 0;
    }

    /** Returns the logical coordinator name of the observed leader in this authority domain. */
    public String getLeaderId() {
        return leaseElection == null ? null : leaseElection.currentLeader().orElse(null);
    }

    public CoordinatorRole getRole() {
        return role.get();
    }

    public long getCurrentEpoch() {
        return epoch.get();
    }

    /** Returns the observed durable control epoch, including on a standby. */
    public long getActiveLeaderEpoch() {
        return leaseElection == null ? 0L : leaseElection.currentLeaderEntry().map(LeaseEntry::epoch).orElse(0L);
    }

    /** Confirms the cached term against durable authority at a metadata commit boundary. */
    public boolean isCurrentControlTerm() {
        if (leaseElection == null) return false;
        Optional<LeaseEntry> active = leaseElection.currentLeaderEntry();
        if (active.isEmpty()) {
            return false;
        }
        long activeEpoch = active.orElseThrow().epoch();
        epoch.accumulateAndGet(activeEpoch, Math::max);
        return epoch.get() == activeEpoch;
    }

    /**
     * This coordinator's own node id (null before {@link #start}). A-FENCE-01: used to stamp the
     * owning coordinator on durable write intents.
     */
    public String getLocalNodeId() {
        return localNodeId.get();
    }

    public boolean validateExecutionToken(String queryId, long fencingToken) {
        return ownership.isCurrentToken(queryId, fencingToken);
    }

    /** Reads the selected backend, including a remote owner's exact live grant, never the local stamping cache. */
    public Optional<ExecutionAnchor> currentDurableExecutionAnchor(String executionId) {
        return ownership.currentDurableAnchor(executionId);
    }

    /** Performs an authoritative store check at a side-effecting commit boundary. */
    public boolean validateDurableExecutionToken(String queryId, long fencingToken) {
        return ownership.isDurablyCurrent(queryId, fencingToken);
    }

    /** Returns this process's locally cached execution anchor for task stamping. */
    public ExecutionAnchor requireExecutionAnchor(String executionId) {
        return ownership.localAnchor(executionId).orElseThrow(() ->
                new IllegalStateException(
                        "No live local execution anchor: " + executionId));
    }

    /** An authenticated retry can claim only its original SQL execution. */
    public Optional<ExecutionAnchor> claimOriginalRead(ExecutionAnchorStore.OriginalRead original) {
        return ownership.claimOriginalRead(original,
                Objects.requireNonNull(localNodeId.get(), "coordinator is not started"), requireLocalIncarnation());
    }

    /** Atomically claims a bounded batch of expired executions for recovery. */
    public List<ExecutionAnchor> claimExpiredExecutions(int maxBatchSize) {
        return ownership.claimExpired(
                Objects.requireNonNull(localNodeId.get(), "coordinator is not started"),
                requireLocalIncarnation(), maxBatchSize);
    }

    /** Releases an exact recovery grant after its execution is established to have no remaining work. */
    public boolean releaseRecoveryClaim(ExecutionAnchor anchor) {
        return ownership.release(anchor);
    }

    /** Releases the original local grant after the execution and its owned resources have drained. */
    public boolean releaseLocallyDrainedQuery(ExecutionAnchor anchor,
            Optional<Predicate<ExecutionAnchor>> durableRetirement) {
        if (!anchor.ownerId().equals(localNodeId.get())
                || !anchor.ownerIncarnation().equals(localIncarnation.get())) return false;
        if (!ownership.releaseLocallyDrainedQuery(anchor, durableRetirement)) return false;
        recordQueryRetirement(LOCAL_RETIREMENT);
        return true;
    }

    /** Checks retirement only for an observer of locally drained work handed to recovery. */
    public boolean isQueryRetired(String queryId) {
        return ownership.isQueryRetired(queryId);
    }

    /** Retires a drained SQL predecessor, preserving grants that still own durable dependencies. */
    public boolean releaseDrainedRecoveryClaim(ExecutionAnchor anchor, boolean remoteShuffle) {
        if (!ownership.releaseDrainedQuery(anchor, remoteShuffle)) return false;
        recordQueryRetirement(RECOVERED_RETIREMENT);
        return true;
    }

    private void recordQueryRetirement(MetricAttributes path) {
        if (queryRetirements == null) return;
        try {
            queryRetirements.add(1, path);
        } catch (RuntimeException failure) {
            if (retirementMetricFailed.compareAndSet(false, true)) {
                LOG.warn("event=query_retirement_metric_recording_failed", failure);
            }
        }
    }

    /** Relinquishes one failed recovery claim without marking the query complete. */
    public boolean yieldExecution(ExecutionAnchor anchor) {
        return ownership.yield(anchor);
    }

    /** Makes all executions owned by this exact process eligible for takeover. */
    public int yieldLocalExecutions() {
        String nodeId = Objects.requireNonNull(
                localNodeId.get(), "coordinator is not started");
        return ownership.yieldOwned(nodeId, requireLocalIncarnation());
    }

    /** Returns the unique identity of this Coordinator process. */
    public String getLocalIncarnation() {
        return requireLocalIncarnation();
    }

    public void onFailover(Consumer<String> callback) {
        this.failoverCallback.set(callback);
    }

    /**
     * Registers a callback invoked when this node loses singleton control leadership.
     * The callback stops only leader-exclusive control loops; query admission and
     * execution remain active on this healthy Coordinator. The callback must be idempotent:
     * shutdown may repeat cleanup after a partially failed demotion. Failures propagate to the
     * lifecycle owner and do not prevent remote release/registry cleanup from being attempted.
     */
    public void onDemotion(Runnable callback) {
        this.demotionCallback.set(callback);
    }

    private synchronized boolean beginStartup() {
        if (controlStopped) throw new IllegalStateException("Coordinator control has already drained");
        return running.compareAndSet(false, true);
    }

    /**
     * Stops singleton callbacks and relinquishes the registered process's grant
     * before its external membership leaves Ready. Query anchors must stay bound
     * until the execution owner confirms physical task drain and calls close.
     */
    public void stopExternalControl() {
        if (!externalMembership) throw new IllegalStateException("Control requires external membership");
        if (leaseElection == null) return;
        synchronized (this) {
            controlStopped = true;
            running.set(false);
        }
        var scheduler = electionScheduler;
        if (scheduler != null) {
            scheduler.cancelScheduledTask();
            scheduler.shutdown();
        }
        String node = localNodeId.get();
        if (node != null) stepDown(node);
    }

    /** Starts query ownership and, when selected, control election, renewal and standby detection. */
    public void start(String coordinatorId) {
        Objects.requireNonNull(coordinatorId, "coordinatorId must not be null");
        CoordinatorExecutionAuthority authority = processAuthority;
        if (authority != null && !authority.coordinatorId().equals(coordinatorId)) {
            throw new IllegalArgumentException("HA node differs from bound process authority");
        }
        if (!beginStartup()) {
            LOG.warn("event=ha_start_ignored coordinatorId={} reason=already_running", coordinatorId);
            return;
        }
        localNodeId.set(coordinatorId);
        if (leaseElection == null) {
            role.set(CoordinatorRole.STANDBY);
            LOG.info("event=query_ownership_started coordinatorId={} controlElection=false", coordinatorId);
            return;
        }
        localIncarnation.compareAndSet(null, UUID.randomUUID().toString());
        try {
            electionScheduler = new ElectionScheduler(config, running, createSchedulerCallback());
            electionScheduler.start();
            syncEpochFromLease();
            if (registryClient != null) {
                registryClient.register(coordinatorId, requireLocalIncarnation(), epoch.get());
            }
            if (tryBecomeLeader(coordinatorId)) {
                role.set(CoordinatorRole.LEADER);
                electionScheduler.scheduleLeaseRenewal(coordinatorId);
                LOG.info("event=ha_started coordinatorId={} role=LEADER", coordinatorId);
            } else {
                role.set(CoordinatorRole.STANDBY);
                electionScheduler.scheduleFailureDetection(coordinatorId);
                LOG.info("event=ha_started coordinatorId={} role=STANDBY", coordinatorId);
            }
        } catch (RuntimeException | Error failure) {
            try {
                close();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private ElectionScheduler.Callback createSchedulerCallback() {
        return new SchedulerCallback();
    }

    /** Binds election callbacks to the local process. */
    private final class SchedulerCallback implements ElectionScheduler.Callback {

        @Override
        public boolean renewLease(String coordinatorId) {
            return HighAvailabilityCoordinationService.this.renewLease(coordinatorId);
        }

        @Override
        public boolean tryBecomeLeader(String coordinatorId) {
            return HighAvailabilityCoordinationService.this.tryBecomeLeader(coordinatorId);
        }

        @Override
        public Optional<String> currentLeader() {
            Optional<LeaseEntry> current = leaseElection.currentLeaderEntry();
            current.ifPresent(entry -> epoch.accumulateAndGet(entry.epoch(), Math::max));
            return current.map(LeaseEntry::holderId);
        }

        @Override
        public void onLeaseRenewalFailed(String coordinatorId) {
            LeaseEntry held = localLease.getAndSet(null);
            role.set(CoordinatorRole.STANDBY);
            knownLeaderId.set(null);
            Throwable failure = cleanup(null, HighAvailabilityCoordinationService.this::notifyDemotion);
            if (held != null) failure = cleanup(failure, () -> publishStandby(coordinatorId, held.epoch()));
            if (failure instanceof RuntimeException runtime) throw runtime;
            if (failure instanceof Error error) throw error;
            LOG.info("event=lease_renewal_failed coordinator={} epoch={} queryOwnershipRetained=true",
                    coordinatorId, epoch.get());
            LOG.error("event=coordinator_alarm severity=CRITICAL component=ha_lease_renewal "
                            + "message=\"lease renewal failed; coordinator demoted — coordination store "
                            + "(HA single point of failure) unreachable or contended\" coordinator={} epoch={}",
                    coordinatorId, epoch.get());
        }

        @Override
        public void onHeartbeatTick(String coordinatorId) {
            refreshRegistryHeartbeat(coordinatorId);
            renewExecutionAnchors(coordinatorId);
        }
    }

    @Override
    public void close() {
        running.set(false);
        role.set(CoordinatorRole.STOPPED);
        knownLeaderId.set(null);
        Throwable failure = null;
        ElectionScheduler sched = electionScheduler;
        if (sched != null) {
            failure = cleanup(failure, sched::cancelScheduledTask);
            failure = cleanup(failure, sched::shutdown);
        }
        failure = cleanup(failure, this::notifyDemotion);
        String nodeId = localNodeId.get();
        String incarnation = localIncarnation.get();
        if (nodeId != null && incarnation != null) {
            failure = cleanup(failure, this::yieldLocalExecutions);
        }
        LeaseEntry held = localLease.getAndSet(null);
        if (nodeId != null) {
            if (held != null) {
                failure = cleanup(failure, () -> leaseElection.release(nodeId, held.epoch()));
            }
            if (registryClient != null && incarnation != null) {
                failure = cleanup(failure, () -> registryClient.registry().unregister(nodeId, incarnation));
            }
        }
        failure = cleanup(failure, ownership::clear);
        CoordinatorExecutionAuthority authority = processAuthority;
        if (authority != null) {
            failure = cleanup(failure, () -> authority.unbindQueryOwnership(ownership));
        }
        localIncarnation.set(null);
        LOG.info("event=ha_service_closed epoch={}", epoch.get());
        if (failure instanceof RuntimeException runtime) throw runtime;
        if (failure instanceof Error error) throw error;
    }

    private static Throwable cleanup(Throwable primary, Runnable action) {
        try {
            action.run();
        } catch (RuntimeException | Error failure) {
            if (primary == null) return failure;
            if (failure != primary) primary.addSuppressed(failure);
        }
        return primary;
    }

    private void notifyFailover(String newLeaderId) {
        Consumer<String> callback = failoverCallback.get();
        if (callback != null) callback.accept(newLeaderId);
    }

    private void notifyDemotion() {
        Runnable callback = demotionCallback.get();
        if (callback != null) callback.run();
    }

    /** Updates the heartbeat only for locally managed registration. */
    private void refreshRegistryHeartbeat(String coordinatorId) {
        if (registryClient != null && !registryClient.registry().heartbeat(coordinatorId, requireLocalIncarnation())) {
            throw new IllegalStateException("Coordinator registration lost before heartbeat");
        }
    }

    private void renewExecutionAnchors(String coordinatorId) {
        if (processAuthority != null) return;
        String incarnation = requireLocalIncarnation();
        if (!ownership.renewOwned(coordinatorId, incarnation)) {
            throw new IllegalStateException(
                    "One or more execution anchors could not be renewed");
        }
    }

    private String requireLocalIncarnation() {
        String incarnation = localIncarnation.get();
        if (incarnation == null) {
            incarnation = UUID.randomUUID().toString();
            if (!localIncarnation.compareAndSet(null, incarnation)) {
                incarnation = localIncarnation.get();
            }
        }
        return incarnation;
    }

    private void publishStandby(String coordinatorId, long term) {
        if (registryClient != null) {
            registryClient.registry().updateRole(
                    coordinatorId, requireLocalIncarnation(), CoordinatorRole.STANDBY, term);
        }
    }

    /** Advance local epoch to at least the durable value before election. */
    private void syncEpochFromLease() {
        leaseElection.currentLeaderEntry().ifPresent(entry -> {
            long persistedEpoch = entry.epoch();
            epoch.updateAndGet(current -> Math.max(current, persistedEpoch));
            LOG.debug("event=epoch_synced persistedEpoch={} localEpoch={}",
                    persistedEpoch, epoch.get());
        });
    }
}
