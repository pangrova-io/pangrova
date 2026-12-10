package org.pangrova.coordinator.maintenance;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.coordinator.maintenance.PhysicalGcExecutor.Result;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.pangrova.coordinator.maintenance.enums.DomainStatus;
import org.pangrova.coordinator.maintenance.enums.GcDomain;

class UnifiedGcCoordinatorTest {
    private static final Instant NOW = Instant.parse("2026-12-10T00:00:00Z");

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
