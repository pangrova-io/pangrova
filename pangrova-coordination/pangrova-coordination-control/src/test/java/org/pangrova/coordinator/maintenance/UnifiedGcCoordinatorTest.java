package org.pangrova.coordinator.maintenance;

import org.pangrova.coordinator.maintenance.contract.ExactGcContext;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.coordinator.maintenance.PhysicalGcExecutor.Result;
import org.pangrova.coordinator.maintenance.UnifiedGcCoordinator.ScheduledFence;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import org.pangrova.coordinator.maintenance.enums.DomainStatus;
import org.pangrova.coordinator.maintenance.enums.GcDomain;

class UnifiedGcCoordinatorTest {
    private static final Instant NOW = Instant.parse("2026-12-10T00:00:00Z");

    @Test
    void snapshotPassKeepsTheTableRunAndLosesAuthorityDuringPlanning() {
        var run = java.util.UUID.randomUUID();
        var current = new java.util.concurrent.atomic.AtomicLong(19L);
        var snapshot = new ScheduledFence(GcDomain.SNAPSHOT, 19, epoch -> epoch == current.get());
        var cutoff = NOW.minus(Duration.ofDays(10));
        assertThrows(IllegalArgumentException.class, () -> UnifiedGcCoordinator.runSnapshotExpiration(
                run, cutoff, new ScheduledFence(GcDomain.FILE, 19, epoch -> true), context -> 1));
        assertThrows(java.util.concurrent.CancellationException.class, () ->
                UnifiedGcCoordinator.runSnapshotExpiration(run, cutoff, snapshot, context -> {
                    assertEquals(run.toString(), context.cycleId());
                    assertEquals(cutoff, context.cutoff());
                    assertEquals(19L, context.leaderEpoch().orElseThrow());
                    current.incrementAndGet();
                    context.requireCurrent().run();
                    throw new AssertionError("Replacement maintenance owner admitted");
                }));
        assertThrows(java.util.concurrent.CancellationException.class, () ->
                UnifiedGcCoordinator.runSnapshotExpiration(run, cutoff, snapshot, context -> {
                    throw new AssertionError("Stale execution reached the SDK");
                }));
    }

    @Test
    void onlyDrainedDatasetRetirementCanAcknowledgeItsArtifact() {
        var clock = Clock.fixed(NOW, ZoneOffset.UTC);
        var dataset = executor(GcDomain.DATASET, () -> new Result(1, 0, 0));
        var file = executor(GcDomain.FILE, () -> new Result(1, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> UnifiedGcCoordinator.runScheduledDomain(dataset,
                clock, new ScheduledFence(GcDomain.DATASET, 1, token -> true)));
        assertThrows(IllegalArgumentException.class, () -> UnifiedGcCoordinator.runDatasetArtifact(
                file, clock, () -> {}, () -> {}));
        var events = new ArrayList<String>();
        var result = UnifiedGcCoordinator.runDatasetArtifact(dataset, clock, () -> events.add("owner"),
                () -> events.add("record"));
        assertEquals(List.of("owner", "owner", "record"), events);
        assertEquals(1, result.result().orElseThrow().collected());
        assertThrows(IllegalStateException.class, () -> UnifiedGcCoordinator.runDatasetArtifact(dataset,
                clock, () -> {}, () -> { throw new IllegalStateException("Lost receipt"); }));
    }

    @Test
    void scheduledPassCannotBorrowAnotherDomainsEpochOrReportRetiredWorkAsCompleted() {
        var clock = Clock.fixed(NOW, ZoneOffset.UTC);
        var indexRuns = new java.util.concurrent.atomic.AtomicInteger();
        var index = executor(GcDomain.INDEX, () -> new Result(indexRuns.incrementAndGet(), 0, 0));
        assertThrows(IllegalArgumentException.class, () -> UnifiedGcCoordinator.runScheduledDomain(index, clock,
                new ScheduledFence(GcDomain.MATERIALIZATION, 8, epoch -> true)));
        assertEquals(DomainStatus.NOT_RUN, UnifiedGcCoordinator.runScheduledDomain(index, clock,
                new ScheduledFence(GcDomain.INDEX, 7, epoch -> epoch == 8)).status());
        assertEquals(0, indexRuns.get());
        assertEquals(DomainStatus.COMPLETED, UnifiedGcCoordinator.runScheduledDomain(index, clock,
                new ScheduledFence(GcDomain.INDEX, 8, epoch -> epoch == 8)).status());

        var materializationEpoch = new java.util.concurrent.atomic.AtomicLong(7);
        var materialization = new PhysicalGcExecutor() {
            @Override public GcDomain domain() { return GcDomain.MATERIALIZATION; }
            @Override public Duration minimumRetention() { return Duration.ofHours(1); }
            @Override public Result collectExact(ExactGcContext context) {
                assertEquals(NOW.minus(Duration.ofHours(1)), context.cutoff());
                assertEquals(7, context.leaderEpoch().orElseThrow());
                materializationEpoch.set(9);
                context.requireCurrent().run();
                throw new AssertionError("Old authority cannot reach physical work");
            }
        };
        assertEquals(DomainStatus.INTERRUPTED, UnifiedGcCoordinator.runScheduledDomain(
                materialization, clock, new ScheduledFence(GcDomain.MATERIALIZATION, 7,
                        epoch -> materializationEpoch.get() == epoch)).status());
        assertEquals(1, indexRuns.get());
    }

    @Test
    void preservesSeparateIndexCountersAndKnownMaterializationFailures() {
        var election = election(new InMemoryDistributedLease());
        try (var coordinator = new UnifiedGcCoordinator(List.of(
                executor(GcDomain.INDEX, () -> new Result(3, 2, 0)),
                executor(GcDomain.MATERIALIZATION, () -> new Result(5, 0, 4))),
                election, GcCoordinatorSettings.defaults(), Clock.fixed(NOW, ZoneOffset.UTC))) {
            var report = coordinator.runOnce();
            assertEquals(3, report.indexOrphaned());
            assertEquals(2, report.indexPurged());
            assertEquals(5, report.materializationCollected());
            assertEquals(4, report.materializationFailed());
            assertEquals(10, report.totalReclaimed());
            assertEquals(DomainStatus.COMPLETED, report.observations().get(GcDomain.INDEX).status());
            assertEquals(DomainStatus.UNREGISTERED, report.observations().get(GcDomain.FILE).status());
            assertTrue(report.observations().get(GcDomain.FILE).result().isEmpty());
        } finally {
            election.release();
        }
    }

    @Test
    void distinguishesFailedNoOpAndUnscheduledDomain() {
        var election = election(new InMemoryDistributedLease());
        var visited = new ArrayList<GcDomain>();
        try (var coordinator = new UnifiedGcCoordinator(List.of(
                executor(GcDomain.INDEX, () -> {
                    visited.add(GcDomain.INDEX);
                    throw new IllegalStateException("index pass failed");
                }), executor(GcDomain.FILE, () -> {
                    visited.add(GcDomain.FILE);
                    return new Result(0, 0, 0);
                }), executor(GcDomain.SNAPSHOT, () -> {
                    throw new AssertionError("not scheduled");
                })), election, settings(Map.of(GcDomain.INDEX, Duration.ofHours(1),
                        GcDomain.FILE, Duration.ofHours(1)), List.of(GcDomain.INDEX, GcDomain.FILE)),
                Clock.fixed(NOW, ZoneOffset.UTC))) {
            var report = coordinator.runOnce();
            assertEquals(List.of(GcDomain.INDEX, GcDomain.FILE), visited);
            assertEquals(DomainStatus.FAILED, report.observations().get(GcDomain.INDEX).status());
            assertTrue(report.observations().get(GcDomain.INDEX).result().isEmpty());
            assertEquals(DomainStatus.COMPLETED, report.observations().get(GcDomain.FILE).status());
            assertEquals(new Result(0, 0, 0), report.observations().get(GcDomain.FILE).result().orElseThrow());
            assertEquals(DomainStatus.NOT_SCHEDULED, report.observations().get(GcDomain.SNAPSHOT).status());
            assertEquals(DomainStatus.UNREGISTERED, report.observations().get(GcDomain.MATERIALIZATION).status());
            assertFalse(report.isEmpty());
        } finally {
            election.release();
        }
    }

    @Test
    void leaderSkipDoesNotPretendToHaveScannedRegisteredDomain() {
        var lease = new InMemoryDistributedLease();
        var holder = new MaintenanceLeaderElection(lease, "other");
        assertTrue(holder.tryAcquireOrRenew());
        try (var coordinator = new UnifiedGcCoordinator(List.of(executor(GcDomain.INDEX, () -> {
            throw new AssertionError("not run");
        })), election(lease), GcCoordinatorSettings.defaults(), Clock.fixed(NOW, ZoneOffset.UTC))) {
            var report = coordinator.runOnce();
            assertEquals(DomainStatus.NOT_RUN, report.observations().get(GcDomain.INDEX).status());
            assertTrue(report.observations().get(GcDomain.INDEX).result().isEmpty());
            assertEquals(Duration.ZERO, report.duration());
        } finally {
            holder.release();
        }
    }

    /**
     * A domain that protects less than the retention the coordinator promises must never be run:
     * it would collect resources the deployment policy still covers, and no grant can make it safe.
     */
    @Test
    void domainProtectingLessThanGrantedRetentionIsDeclinedNotCollected() {
        var election = election(new InMemoryDistributedLease());
        var visited = new ArrayList<GcDomain>();
        var underProtected = executor(GcDomain.INDEX, Duration.ofHours(1), () -> {
            visited.add(GcDomain.INDEX);
            return new Result(1, 1, 0);
        });
        var exactBoundary = executor(GcDomain.MATERIALIZATION, Duration.ofDays(1), () -> {
            visited.add(GcDomain.MATERIALIZATION);
            return new Result(2, 0, 0);
        });
        try (var coordinator = new UnifiedGcCoordinator(List.of(underProtected, exactBoundary), election,
                settings(Map.of(GcDomain.INDEX, Duration.ofDays(1), GcDomain.MATERIALIZATION, Duration.ofDays(1)),
                        List.of(GcDomain.INDEX, GcDomain.MATERIALIZATION)), Clock.fixed(NOW, ZoneOffset.UTC))) {
            var report = coordinator.runOnce();
            assertEquals(List.of(GcDomain.MATERIALIZATION), visited);
            assertEquals(DomainStatus.DEFERRED_POLICY, report.observations().get(GcDomain.INDEX).status());
            assertTrue(report.observations().get(GcDomain.INDEX).result().isEmpty());
            assertEquals(0, report.indexOrphaned());
            assertEquals(2, report.materializationCollected());
            // A declined domain is an actionable condition, not an idle cycle.
            assertFalse(report.isEmpty());
        } finally {
            election.release();
        }
    }

    /** Each domain is measured against its own retention, from one reference instant. */
    @Test
    void everyDomainGetsItsOwnCutoffFromOneCycleReferenceInstant() {
        var election = election(new InMemoryDistributedLease());
        var contexts = new ArrayList<ExactGcContext>();
        var capture = executor(GcDomain.INDEX, Duration.ofDays(1), () -> {
            return new Result(0, 0, 0);
        }, contexts::add);
        var fileCapture = executor(GcDomain.FILE, Duration.ofDays(30), () -> {
            return new Result(0, 0, 0);
        }, contexts::add);
        try (var coordinator = new UnifiedGcCoordinator(List.of(capture, fileCapture), election,
                settings(Map.of(GcDomain.INDEX, Duration.ofDays(1), GcDomain.FILE, Duration.ofDays(30)),
                        List.of(GcDomain.INDEX, GcDomain.FILE)), Clock.fixed(NOW, ZoneOffset.UTC))) {
            coordinator.runOnce();
            assertEquals(2, contexts.size());
            assertEquals(NOW.minus(Duration.ofDays(1)), contexts.get(0).cutoff());
            assertEquals(NOW.minus(Duration.ofDays(30)), contexts.get(1).cutoff());
            assertEquals(contexts.get(0).cycleId(), contexts.get(1).cycleId());
        } finally {
            election.release();
        }
    }

    /**
     * A destructive domain pass is authorized by the epoch verified at that domain's own boundary, so
     * a lease taken over during a long earlier pass cannot let the next domain collect with a stale token.
     */
    @Test
    void fencingEpochIsVerifiedPerDomainAndMidCycleLeaseLossStopsTheCycle() {
        var lease = new RevocableLease();
        var election = new MaintenanceLeaderElection(lease, "gc-coordinator");
        var contexts = new ArrayList<ExactGcContext>();
        var visited = new ArrayList<GcDomain>();
        var index = executor(GcDomain.INDEX, Duration.ofDays(1), () -> {
            visited.add(GcDomain.INDEX);
            lease.revoke();
            return new Result(1, 0, 0);
        }, contexts::add);
        var materialization = executor(GcDomain.MATERIALIZATION, Duration.ofDays(1), () -> {
            visited.add(GcDomain.MATERIALIZATION);
            return new Result(1, 0, 0);
        }, contexts::add);
        try (var coordinator = new UnifiedGcCoordinator(List.of(index, materialization), election,
                settings(Map.of(GcDomain.INDEX, Duration.ofDays(1),
                        GcDomain.MATERIALIZATION, Duration.ofDays(1)),
                        List.of(GcDomain.INDEX, GcDomain.MATERIALIZATION)), Clock.fixed(NOW, ZoneOffset.UTC))) {
            var report = coordinator.runOnce();
            assertEquals(List.of(GcDomain.INDEX), visited);
            assertEquals(1, contexts.size());
            assertTrue(contexts.get(0).leaderEpoch().isPresent());
            assertEquals(DomainStatus.COMPLETED, report.observations().get(GcDomain.INDEX).status());
            assertEquals(DomainStatus.NOT_RUN, report.observations().get(GcDomain.MATERIALIZATION).status());
            assertTrue(report.observations().get(GcDomain.MATERIALIZATION).result().isEmpty());
        } finally {
            election.release();
        }
    }

    /** Lease backend whose holder can be taken over, as a durable backend does on expiry. */
    private static final class RevocableLease implements DistributedLease {
        private final InMemoryDistributedLease delegate = new InMemoryDistributedLease();
        private volatile boolean revoked;

        void revoke() {
            revoked = true;
        }

        @Override
        public Optional<LeaseEntry> tryAcquire(String leaseKey, String holderId, Duration duration) {
            return revoked ? Optional.empty() : delegate.tryAcquire(leaseKey, holderId, duration);
        }

        @Override
        public boolean tryRenew(String leaseKey, String holderId, long epoch, Duration duration) {
            return !revoked && delegate.tryRenew(leaseKey, holderId, epoch, duration);
        }

        @Override
        public boolean release(String leaseKey, String holderId, long epoch) {
            return delegate.release(leaseKey, holderId, epoch);
        }

        @Override
        public Optional<LeaseEntry> currentHolder(String leaseKey) {
            return revoked ? Optional.empty() : delegate.currentHolder(leaseKey);
        }
    }

    private static MaintenanceLeaderElection election(InMemoryDistributedLease lease) {
        return new MaintenanceLeaderElection(lease, "gc-coordinator");
    }

    private static GcCoordinatorSettings settings(Map<GcDomain, Duration> retention, List<GcDomain> priority) {
        Map<GcDomain, Duration> values = new EnumMap<>(GcDomain.class);
        values.putAll(retention);
        return new GcCoordinatorSettings(values, priority);
    }

    private static PhysicalGcExecutor executor(GcDomain domain, Supplier<Result> result) {
        return executor(domain, Duration.ofDays(1), result, ignored -> { });
    }

    private static PhysicalGcExecutor executor(GcDomain domain, Duration minimumRetention,
            Supplier<Result> result) {
        return executor(domain, minimumRetention, result, ignored -> { });
    }

    private static PhysicalGcExecutor executor(GcDomain domain, Duration minimumRetention,
            Supplier<Result> result, java.util.function.Consumer<ExactGcContext> observed) {
        return new PhysicalGcExecutor() {
            @Override public GcDomain domain() { return domain; }
            @Override public Duration minimumRetention() { return minimumRetention; }
            @Override public Result collectExact(ExactGcContext context) {
                observed.accept(context);
                return result.get();
            }
        };
    }
}
