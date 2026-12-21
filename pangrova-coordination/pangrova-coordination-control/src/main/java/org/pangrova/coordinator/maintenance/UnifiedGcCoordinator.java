package org.pangrova.coordinator.maintenance;

import org.pangrova.coordinator.maintenance.contract.ExactGcContext;
import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.coordinator.maintenance.GcCoordinatorReport.DomainObservation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.LongPredicate;
import org.pangrova.coordinator.maintenance.enums.DomainStatus;
import org.pangrova.coordinator.maintenance.enums.GcDomain;

/**
 * Runs one coordinated physical garbage-collection pass over registered domains.
 *
 * <p>The coordinator owns exactly three things: the retention promised to each
 * scheduled domain, the fencing epoch handed to a domain at its own side-effecting
 * boundary, and the per-domain observation that keeps a skipped, deferred,
 * failed and completed domain distinguishable in the report. Eligibility rules and
 * physical deletion stay inside the domain. That is why an executor whose own minimum
 * retention is shorter than the promised retention is not run at all: it would collect
 * resources this deployment still guarantees to keep.</p>
 *
 * <p>The epoch is re-verified for every domain instead of once per cycle, so a lease lost
 * during a long domain pass cannot authorize the next domain's deletion with a stale token.</p>
 *
 * <p>Scheduling is deliberately not owned here. Index collection runs on the index GC's
 * own scheduler gated by {@link MaintenanceLeaderElection}, while materialization
 * collection is driven by the maintenance tick under the HA election. Those two
 * leadership authorities are not interchangeable, so this class must not become the sole
 * scheduler before they are unified; doing so would let a Coordinator that holds one lease
 * collect resources while the other lease holder is still deciding about them.</p>
 */
public final class UnifiedGcCoordinator implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(UnifiedGcCoordinator.class);

    private final Map<GcDomain, PhysicalGcExecutor> executors;
    private final MaintenanceLeaderElection leaderElection;
    private final GcCoordinatorSettings settings;
    private final Clock clock;
    private final AtomicBoolean running = new AtomicBoolean();

    /**
     * Creates the coordinator with domain executors, leader gate and policy settings.
     *
     * @param executors       GC executors keyed by domain
     * @param leaderElection  maintenance leader election
     * @param settings        coordinator policy settings
     * @param clock           reference clock for every retention floor in a cycle
     */
    public UnifiedGcCoordinator(List<PhysicalGcExecutor> executors,
            MaintenanceLeaderElection leaderElection, GcCoordinatorSettings settings, Clock clock) {
        Objects.requireNonNull(executors, "executors");
        Objects.requireNonNull(leaderElection, "leaderElection");
        Objects.requireNonNull(settings, "settings");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.executors = new EnumMap<>(GcDomain.class);
        for (PhysicalGcExecutor executor : executors) {
            requireScheduledDomain(executor);
            if (this.executors.put(executor.domain(), executor) != null) {
                throw new IllegalArgumentException(
                        "Duplicate GC executor for domain: " + executor.domain());
            }
        }
        this.leaderElection = leaderElection;
        this.settings = settings;
        LOG.info("event=gc_coordinator_registered domains={} scheduledDomains={} retentionByDomain={}",
                this.executors.keySet(), settings.domainPriority(), settings.retentionByDomain());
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
        Instant startedAt = clock.instant();
        if (!leaderElection.tryAcquireOrRenew()) {
            LOG.debug("event=gc_coordinator_skipped reason=not_leader");
            return new GcCoordinatorReport(initialObservations(), startedAt, startedAt);
        }
        if (!running.compareAndSet(false, true)) {
            LOG.debug("event=gc_coordinator_skipped reason=concurrent_cycle");
            return new GcCoordinatorReport(initialObservations(), startedAt, startedAt);
        }
        try {
            return runCycle(startedAt);
        } finally {
            running.set(false);
        }
    }

    private GcCoordinatorReport runCycle(Instant startedAt) {
        String cycleId = "gc-" + UUID.randomUUID();
        Map<GcDomain, DomainObservation> observations = initialObservations();
        for (GcDomain domain : settings.domainPriority()) {
            PhysicalGcExecutor executor = executors.get(domain);
            if (executor == null) {
                continue;
            }
            Duration retention = settings.retentionFor(domain).orElseThrow();
            if (executor.minimumRetention().compareTo(retention) < 0) {
                observations.put(domain, DomainObservation.withoutResult(DomainStatus.DEFERRED_POLICY));
                LOG.warn("event=gc_domain_deferred cycleId={} domain={} promisedRetention={}"
                        + " domainMinimumRetention={} reason=domain_protection_below_promised_retention",
                        cycleId, domain, retention, executor.minimumRetention());
                continue;
            }
            OptionalLong epoch = leaderElection.acquireOrRenewEpoch();
            if (epoch.isEmpty()) {
                LOG.warn("event=gc_coordinator_leader_lost cycleId={} domain={} reason=epoch_unverifiable",
                        cycleId, domain);
                break;
            }
            try {
                var result = executor.collectExact(new ExactGcContext(startedAt.minus(retention), epoch, cycleId));
                observations.put(domain, completed(domain, result));
                if (result.collected() != 0 || result.purged() != 0 || result.failed() != 0) {
                    LOG.info("event=gc_domain_completed cycleId={} domain={} collected={} purged={} failed={}",
                            cycleId, domain, result.collected(), result.purged(), result.failed());
                }
            } catch (RuntimeException failure) {
                observations.put(domain, DomainObservation.withoutResult(DomainStatus.FAILED));
                LOG.error("event=gc_domain_failed cycleId={} domain={} error={}",
                        cycleId, domain, failure.getMessage(), failure);
            }
        }

        GcCoordinatorReport report = new GcCoordinatorReport(observations, startedAt, clock.instant());
        if (!report.isEmpty()) {
            LOG.info("event=gc_coordinator_completed cycleId={} total={} durationMs={}",
                    cycleId, report.totalReclaimed(), report.duration().toMillis());
        }
        return report;
    }

    /** Exact token of a particular domain's active scheduler or single authorized job. */
    public record ScheduledFence(GcDomain domain, long epoch, LongPredicate stillOwns) {
        public ScheduledFence {
            Objects.requireNonNull(domain, "domain");
            Objects.requireNonNull(stillOwns, "stillOwns");
        }

        private void requireCurrent() {
            if (epoch <= 0 || !stillOwns.test(epoch)) {
                throw new CancellationException("Original GC domain lease retired");
            }
        }
    }

    /**
     * One pass on a domain's existing runner. The captured token is never renewed
     * or replaced here, and cannot authorize another domain. Retirement policy belongs to
     * the domain owner; this path does not introduce a new cadence or retention setting.
     */
    public static DomainObservation runScheduledDomain(PhysicalGcExecutor executor, Clock clock,
            ScheduledFence fence) {
        Objects.requireNonNull(executor, "executor");
        Objects.requireNonNull(clock, "clock");
        Objects.requireNonNull(fence, "fence");
        requireScheduledDomain(executor);
        var domain = executor.domain();
        if (domain != fence.domain()) throw new IllegalArgumentException("GC fence belongs to another domain");
        long originalEpoch = fence.epoch();
        if (originalEpoch <= 0 || !fence.stillOwns().test(originalEpoch)) {
            return DomainObservation.withoutResult(DomainStatus.NOT_RUN);
        }
        return runOwnedDomain(executor, clock, OptionalLong.of(originalEpoch), fence::requireCurrent, () -> {});
    }

    /**
     * Snapshot expiry runs under the admitted table run, never a background leader's grant.
     * Keep the original cutoff across SDK planning. The connector owns the result, including
     * dry runs and metadata-only commits, none of which prove physical object reclamation.
     */
    public static <T> T runSnapshotExpiration(UUID runId, Instant cutoff, ScheduledFence fence,
            Function<ExactGcContext, T> expire) {
        if (fence.domain() != GcDomain.SNAPSHOT) {
            throw new IllegalArgumentException("Snapshot expiration requires its table maintenance fence");
        }
        var context = new ExactGcContext(cutoff, OptionalLong.of(fence.epoch()),
                runId.toString(), fence::requireCurrent);
        fence.requireCurrent();
        T result = expire.apply(context);
        fence.requireCurrent();
        return result;
    }

    private static void requireScheduledDomain(PhysicalGcExecutor executor) {
        if (executor.domain() == GcDomain.DATASET) {
            throw new IllegalArgumentException("A maintenance lease cannot authorize Dataset export reclamation");
        }
    }

    /**
     * A single drained export under the Dataset lifecycle store's exact pending receipt.
     * Its owner is a durable retirement transaction, with no transferable maintenance lease.
     * Recording the observation consumes this authority and must succeed before reporting completion.
     */
    public static DomainObservation runDatasetArtifact(PhysicalGcExecutor executor, Clock clock,
            Runnable requireCurrent, Runnable record) {
        if (executor.domain() != GcDomain.DATASET) {
            throw new IllegalArgumentException("A Dataset retirement can only reclaim its own export");
        }
        return runOwnedDomain(executor, Objects.requireNonNull(clock), OptionalLong.empty(),
                Objects.requireNonNull(requireCurrent), Objects.requireNonNull(record));
    }

    private static DomainObservation runOwnedDomain(PhysicalGcExecutor executor, Clock clock,
            OptionalLong epoch, Runnable requireCurrent, Runnable record) {
        var domain = executor.domain();
        var retention = executor.minimumRetention();
        if (retention.isNegative()) throw new IllegalArgumentException("GC domain retention must not be negative");
        var cycle = "gc-" + UUID.randomUUID();
        try {
            requireCurrent.run();
            var result = executor.collectExact(new ExactGcContext(clock.instant().minus(retention),
                    epoch, cycle, requireCurrent));
            requireCurrent.run();
            var observation = completed(domain, result);
            record.run();
            if (result.collected() != 0 || result.purged() != 0 || result.failed() != 0) {
                LOG.info("event=scheduled_gc_domain_completed cycleId={} domain={} collected={} purged={} failed={}",
                        cycle, domain, result.collected(), result.purged(), result.failed());
            }
            return observation;
        } catch (CancellationException retired) {
            LOG.debug("event=gc_domain_leader_lost cycleId={} domain={}", cycle, domain);
            return DomainObservation.withoutResult(DomainStatus.INTERRUPTED);
        }
    }

    private static DomainObservation completed(GcDomain domain, PhysicalGcExecutor.Result result) {
        if (domain != GcDomain.INDEX && result.purged() != 0) {
            throw new IllegalStateException("Only an index GC can report purged indexes");
        }
        return DomainObservation.completed(result);
    }

    private Map<GcDomain, DomainObservation> initialObservations() {
        Map<GcDomain, DomainObservation> observations = new EnumMap<>(GcDomain.class);
        for (GcDomain domain : GcDomain.values()) {
            DomainStatus status = !executors.containsKey(domain) ? DomainStatus.UNREGISTERED
                    : settings.domainPriority().contains(domain) ? DomainStatus.NOT_RUN : DomainStatus.NOT_SCHEDULED;
            observations.put(domain, DomainObservation.withoutResult(status));
        }
        return observations;
    }

    @Override
    public void close() {
        running.set(false);
        LOG.info("event=gc_coordinator_closed");
    }
}
