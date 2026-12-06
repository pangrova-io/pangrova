package org.pangrova.coordinator.maintenance;

import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for the unified GC coordinator.
 */
class UnifiedGcCoordinatorTest {

    private TestLeaderElection leaderElection;
    private GcCoordinatorSettings settings;

    @BeforeEach
    void setUp() {
        leaderElection = new TestLeaderElection(true);
        settings = GcCoordinatorSettings.defaults();
    }

    @Test
    void runOnceSkipsWhenNotLeader() {
        leaderElection.setLeader(false);
        var executor = new CountingExecutor(PhysicalGcExecutor.GcDomain.INDEX, 5);
        var coordinator = new UnifiedGcCoordinator(List.of(executor), leaderElection, settings);

        var report = coordinator.runOnce();

        assertTrue(report.isEmpty());
        assertEquals(0, executor.callCount());
    }

    @Test
    void runOncePreventsConcurrentCycles() {
        var blockingExecutor = new BlockingExecutor(PhysicalGcExecutor.GcDomain.INDEX);
        var coordinator = new UnifiedGcCoordinator(List.of(blockingExecutor), leaderElection, settings);

        Thread first = new Thread(() -> coordinator.runOnce());
        first.start();
        blockingExecutor.awaitStarted();

        var report = coordinator.runOnce();
        assertTrue(report.isEmpty());

        blockingExecutor.release();
        first.interrupt();
    }

    @Test
    void runOnceCollectsAcrossDomains() {
        var indexExecutor = new CountingExecutor(PhysicalGcExecutor.GcDomain.INDEX, 3);
        var fileExecutor = new CountingExecutor(PhysicalGcExecutor.GcDomain.FILE, 7);
        var snapshotExecutor = new CountingExecutor(PhysicalGcExecutor.GcDomain.SNAPSHOT, 2);
        var coordinator = new UnifiedGcCoordinator(
                List.of(indexExecutor, fileExecutor, snapshotExecutor),
                leaderElection, settings);

        var report = coordinator.runOnce();

        assertEquals(3, report.indexOrphaned());
        assertEquals(7, report.filesReclaimed());
        assertEquals(2, report.snapshotsExpired());
        assertEquals(12, report.totalReclaimed());
        assertFalse(report.isEmpty());
    }

    @Test
    void runOnceContinuesOnDomainFailure() {
        var failingExecutor = new FailingExecutor(PhysicalGcExecutor.GcDomain.INDEX);
        var successExecutor = new CountingExecutor(PhysicalGcExecutor.GcDomain.FILE, 5);
        var coordinator = new UnifiedGcCoordinator(
                List.of(failingExecutor, successExecutor), leaderElection, settings);

        var report = coordinator.runOnce();

        assertEquals(5, report.filesReclaimed());
        assertEquals(0, report.indexOrphaned());
    }

    @Test
    void runOnceRespectsDomainPriority() {
        var order = new java.util.ArrayList<PhysicalGcExecutor.GcDomain>();
        var indexExecutor = new OrderTrackingExecutor(PhysicalGcExecutor.GcDomain.INDEX, order);
        var fileExecutor = new OrderTrackingExecutor(PhysicalGcExecutor.GcDomain.FILE, order);
        var snapshotExecutor = new OrderTrackingExecutor(PhysicalGcExecutor.GcDomain.SNAPSHOT, order);
        var coordinator = new UnifiedGcCoordinator(
                List.of(snapshotExecutor, indexExecutor, fileExecutor),
                leaderElection, settings);

        coordinator.runOnce();

        assertEquals(List.of(
                PhysicalGcExecutor.GcDomain.INDEX,
                PhysicalGcExecutor.GcDomain.FILE,
                PhysicalGcExecutor.GcDomain.SNAPSHOT), order);
    }

    @Test
    void runOncePassesCorrectCutoff() {
        Instant[] capturedCutoff = {null};
        var executor = new PhysicalGcExecutor() {
            @Override
            public GcDomain domain() { return GcDomain.INDEX; }
            @Override
            public int collectExact(ExactGcContext context) {
                capturedCutoff[0] = context.cutoff();
                return 0;
            }
        };
        var coordinator = new UnifiedGcCoordinator(List.of(executor), leaderElection, settings);

        Instant before = Instant.now();
        coordinator.runOnce();
        Instant after = Instant.now();

        assertNotNull(capturedCutoff[0]);
        assertTrue(capturedCutoff[0].isBefore(before));
        assertTrue(capturedCutoff[0].plus(settings.retention()).isBefore(after.plus(Duration.ofSeconds(1))));
    }

    @Test
    void closeStopsCoordinator() {
        var executor = new CountingExecutor(PhysicalGcExecutor.GcDomain.INDEX, 1);
        var coordinator = new UnifiedGcCoordinator(List.of(executor), leaderElection, settings);

        coordinator.close();
        assertFalse(coordinator.isRunning());
    }

    @Test
    void registeredDomainsReturnsConfiguredSet() {
        var indexExecutor = new CountingExecutor(PhysicalGcExecutor.GcDomain.INDEX, 0);
        var fileExecutor = new CountingExecutor(PhysicalGcExecutor.GcDomain.FILE, 0);
        var coordinator = new UnifiedGcCoordinator(
                List.of(indexExecutor, fileExecutor), leaderElection, settings);

        var domains = coordinator.registeredDomains();
        assertEquals(2, domains.size());
        assertTrue(domains.contains(PhysicalGcExecutor.GcDomain.INDEX));
        assertTrue(domains.contains(PhysicalGcExecutor.GcDomain.FILE));
    }

    @Test
    void duplicateDomainThrows() {
        var first = new CountingExecutor(PhysicalGcExecutor.GcDomain.INDEX, 0);
        var second = new CountingExecutor(PhysicalGcExecutor.GcDomain.INDEX, 0);
        assertThrows(IllegalArgumentException.class, () ->
                new UnifiedGcCoordinator(List.of(first, second), leaderElection, settings));
    }

    // Test helpers

    private static class CountingExecutor implements PhysicalGcExecutor {
        private final GcDomain domain;
        private final int result;
        private final AtomicInteger calls = new AtomicInteger();

        CountingExecutor(GcDomain domain, int result) {
            this.domain = domain;
            this.result = result;
        }

        @Override
        public GcDomain domain() { return domain; }

        @Override
        public int collectExact(ExactGcContext context) {
            calls.incrementAndGet();
            return result;
        }

        int callCount() { return calls.get(); }
    }

    private static class FailingExecutor implements PhysicalGcExecutor {
        private final GcDomain domain;

        FailingExecutor(GcDomain domain) { this.domain = domain; }

        @Override
        public GcDomain domain() { return domain; }

        @Override
        public int collectExact(ExactGcContext context) {
            throw new RuntimeException("simulated failure");
        }
    }

    private static class OrderTrackingExecutor implements PhysicalGcExecutor {
        private final GcDomain domain;
        private final List<GcDomain> order;

        OrderTrackingExecutor(GcDomain domain, List<GcDomain> order) {
            this.domain = domain;
            this.order = order;
        }

        @Override
        public GcDomain domain() { return domain; }

        @Override
        public int collectExact(ExactGcContext context) {
            order.add(domain);
            return 0;
        }
    }

    private static class BlockingExecutor implements PhysicalGcExecutor {
        private final GcDomain domain;
        private final java.util.concurrent.CountDownLatch started = new java.util.concurrent.CountDownLatch(1);
        private final java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);

        BlockingExecutor(GcDomain domain) { this.domain = domain; }

        @Override
        public GcDomain domain() { return domain; }

        @Override
        public int collectExact(ExactGcContext context) {
            started.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return 0;
        }

        void awaitStarted() {
            try { started.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }

        void release() { release.countDown(); }
    }

    private static class TestLeaderElection extends MaintenanceLeaderElection {
        private volatile boolean leader;

        TestLeaderElection(boolean leader) {
            super(new NoOpLease(), "test-coordinator");
            this.leader = leader;
        }

        void setLeader(boolean leader) { this.leader = leader; }

        @Override
        public boolean tryAcquireOrRenew() { return leader; }

        @Override
        public OptionalLong verifiedHeldEpoch() {
            return leader ? OptionalLong.of(1) : OptionalLong.empty();
        }
    }

    private static class NoOpLease implements DistributedLease {
        @Override
        public Optional<LeaseEntry> tryAcquire(String key, String candidateId, Duration ttl) {
            return Optional.empty();
        }
        @Override
        public boolean tryRenew(String key, String holderId, long epoch, Duration ttl) {
            return false;
        }
        @Override
        public boolean release(String key, String holderId, long epoch) {
            return false;
        }
        @Override
        public Optional<LeaseEntry> currentHolder(String key) {
            return Optional.empty();
        }
    }
}
