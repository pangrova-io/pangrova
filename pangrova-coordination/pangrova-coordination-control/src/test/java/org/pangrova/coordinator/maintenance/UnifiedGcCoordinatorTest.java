package org.pangrova.coordinator.maintenance;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.coordinator.maintenance.PhysicalGcExecutor.Result;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.pangrova.coordinator.maintenance.enums.DomainStatus;
import org.pangrova.coordinator.maintenance.enums.GcDomain;
import org.pangrova.coordinator.maintenance.PhysicalGcExecutor.Result;

class UnifiedGcCoordinatorTest {

    @Test
    void preservesSeparateIndexCountersAndKnownMaterializationFailures() {
        var election = election(new InMemoryDistributedLease());
        try (var coordinator = new UnifiedGcCoordinator(List.of(
                executor(GcDomain.INDEX, () -> new Result(3, 2, 0)),
                executor(GcDomain.MATERIALIZATION, () -> new Result(5, 0, 4))),
                election, GcCoordinatorSettings.defaults())) {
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
                })), election, new GcCoordinatorSettings(Duration.ofHours(1),
                        List.of(GcDomain.INDEX, GcDomain.FILE)))) {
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
        })), election(lease), GcCoordinatorSettings.defaults())) {
            var report = coordinator.runOnce();
            assertEquals(DomainStatus.NOT_RUN, report.observations().get(GcDomain.INDEX).status());
            assertTrue(report.observations().get(GcDomain.INDEX).result().isEmpty());
            assertEquals(Duration.ZERO, report.duration());
        } finally {
            holder.release();
        }
    }

    private static MaintenanceLeaderElection election(InMemoryDistributedLease lease) {
        return new MaintenanceLeaderElection(lease, "gc-coordinator");
    }

    private static PhysicalGcExecutor executor(GcDomain domain, Supplier<Result> result) {
        return new PhysicalGcExecutor() {
            @Override public GcDomain domain() { return domain; }
            @Override public Result collectExact(ExactGcContext context) { return result.get(); }
        };
    }
}
