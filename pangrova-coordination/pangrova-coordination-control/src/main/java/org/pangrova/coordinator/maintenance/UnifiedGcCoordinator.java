package org.pangrova.coordinator.maintenance;

import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.common.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Unified physical garbage-collection coordinator.
 *
 * <p>Single entry point for all GC operations across index files, materialization
 * generations, FILE entries, and snapshots. The coordinator enforces three
 * invariants before any physical delete:</p>
 *
 * <ol>
 *   <li><b>Leader gate</b> — only the maintenance leader runs GC.</li>
 *   <li><b>Mutual exclusion</b> — no two GC cycles run concurrently.</li>
 *   <li><b>Referential integrity</b> — candidates are verified against active
 *       queries and pins before deletion.</li>
 * </ol>
 *
 * <p>Each registered {@link PhysicalGcExecutor} owns one resource domain. The
 * coordinator builds a verified {@link ExactGcContext} and calls each executor
 * in domain priority order. A failure in one domain does not prevent other
 * domains from running; the coordinator logs and continues.</p>
 */
public final class UnifiedGcCoordinator implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(UnifiedGcCoordinator.class);

    private final Map<PhysicalGcExecutor.GcDomain, PhysicalGcExecutor> executors;
    private final MaintenanceLeaderElection leaderElection;
    private final GcCoordinatorSettings settings;
    private final AtomicBoolean running = new AtomicBoolean();

    /**
     * Creates the coordinator with domain executors and leader gate.
     *
     * @param executors       GC executors keyed by domain
     * @param leaderElection  maintenance leader election
     * @param settings        coordinator policy settings
     */
    public UnifiedGcCoordinator(List<PhysicalGcExecutor> executors,
            MaintenanceLeaderElection leaderElection, GcCoordinatorSettings settings) {
        Objects.requireNonNull(executors, "executors");
        Objects.requireNonNull(leaderElection, "leaderElection");
        Objects.requireNonNull(settings, "settings");
        this.executors = new EnumMap<>(PhysicalGcExecutor.GcDomain.class);
        for (PhysicalGcExecutor executor : executors) {
            if (this.executors.put(executor.domain(), executor) != null) {
                throw new IllegalArgumentException(
                        "Duplicate GC executor for domain: " + executor.domain());
            }
        }
        this.leaderElection = leaderElection;
        this.settings = settings;
    }

    /**
     * Runs one coordinated GC cycle across all registered domains.
     *
     * <p>Skips the cycle if this node is not the maintenance leader or if
     * another cycle is already in progress.</p>
     *
     * @return aggregate report of the cycle
     */
    public GcCoordinatorReport runOnce() {
        Instant startedAt = Instant.now();
        if (!leaderElection.tryAcquireOrRenew()) {
            LOG.debug("event=gc_coordinator_skipped reason=not_leader");
            return GcCoordinatorReport.skipped(startedAt);
        }
        if (!running.compareAndSet(false, true)) {
            LOG.debug("event=gc_coordinator_skipped reason=concurrent_cycle");
            return GcCoordinatorReport.skipped(startedAt);
        }
        try {
            return runCycle(startedAt);
        } finally {
            running.set(false);
        }
    }

    private GcCoordinatorReport runCycle(Instant startedAt) {
        String cycleId = "gc-" + UUID.randomUUID();
        OptionalLong epoch = leaderElection.verifiedHeldEpoch();
        Instant cutoff = startedAt.minus(settings.retention());
        ExactGcContext context = new ExactGcContext(cutoff, epoch, cycleId);

        int indexOrphaned = 0;
        int indexPurged = 0;
        int materializationCollected = 0;
        int materializationFailed = 0;
        int filesReclaimed = 0;
        int snapshotsExpired = 0;

        for (PhysicalGcExecutor.GcDomain domain : settings.domainPriority()) {
            PhysicalGcExecutor executor = executors.get(domain);
            if (executor == null) {
                continue;
            }
            if (!leaderElection.tryAcquireOrRenew()) {
                LOG.warn("event=gc_coordinator_leader_lost cycleId={}", cycleId);
                break;
            }
            try {
                int collected = executor.collectExact(context);
                switch (domain) {
                    case INDEX -> indexOrphaned += collected;
                    case MATERIALIZATION -> materializationCollected += collected;
                    case FILE -> filesReclaimed += collected;
                    case SNAPSHOT -> snapshotsExpired += collected;
                    default -> throw new IllegalStateException("Unknown GC domain: " + domain);
                }
                if (collected > 0) {
                    LOG.info("event=gc_domain_completed cycleId={} domain={} collected={}",
                            cycleId, domain, collected);
                }
            } catch (RuntimeException failure) {
                LOG.error("event=gc_domain_failed cycleId={} domain={} error={}",
                        cycleId, domain, failure.getMessage(), failure);
                if (domain == PhysicalGcExecutor.GcDomain.MATERIALIZATION) {
                    materializationFailed++;
                }
            }
        }

        Instant finishedAt = Instant.now();
        GcCoordinatorReport report = new GcCoordinatorReport(
                indexOrphaned, indexPurged, materializationCollected,
                materializationFailed, filesReclaimed, snapshotsExpired,
                startedAt, finishedAt);
        if (!report.isEmpty()) {
            LOG.info("event=gc_coordinator_completed cycleId={} total={} durationMs={}",
                    cycleId, report.totalReclaimed(), report.duration().toMillis());
        }
        return report;
    }

    /**
     * Returns true if a GC cycle is currently running.
     */
    @VisibleForTesting
    boolean isRunning() {
        return running.get();
    }

    /**
     * Returns the set of registered GC domains.
     */
    @VisibleForTesting
    java.util.Set<PhysicalGcExecutor.GcDomain> registeredDomains() {
        return java.util.Set.copyOf(executors.keySet());
    }

    @Override
    public void close() {
        running.set(false);
        LOG.info("event=gc_coordinator_closed");
    }
}
