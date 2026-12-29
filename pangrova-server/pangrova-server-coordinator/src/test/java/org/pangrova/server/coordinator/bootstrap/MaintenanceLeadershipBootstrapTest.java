package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.coordination.api.leadership.MaintenanceLeadershipListener;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.coordination.api.lease.LeaseEntry;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MaintenanceLeadershipBootstrapTest {

    @Test
    void electedHostDiscoversSchedulesWithoutJdbcOrCatalogReconciliation() throws Exception {
        var lease = new InMemoryDistributedLease();
        var owner = MaintenanceLeaderElection.afterRegistration(lease, () -> "registered-owner");
        var standby = MaintenanceLeaderElection.afterRegistration(lease, () -> "registered-standby");
        var observations = new LinkedBlockingQueue<Long>();
        try (var primary = new ModuleIntegrationBootstrap();
             var secondary = new ModuleIntegrationBootstrap();
             var first = new MaintenanceLeadershipBootstrap(owner, primary);
             var second = new MaintenanceLeadershipBootstrap(standby, secondary)) {
            primary.catalogMaintenance().setQualityDiscovery(() ->
                    observations.add(owner.verifiedHeldEpoch().orElseThrow()));
            secondary.catalogMaintenance().setQualityDiscovery(() ->
                    observations.add(standby.verifiedHeldEpoch().orElseThrow()));
            assertThat(observations).isEmpty();
            first.poll();
            second.poll();
            long epoch = owner.verifiedHeldEpoch().orElseThrow();
            assertThat(standby.verifiedHeldEpoch()).isEmpty();
            assertThat(observations.poll(5, TimeUnit.SECONDS)).isEqualTo(epoch);
            assertThat(primary.getLineageEmitter()).isNull();
            assertThat(secondary.getLineageEmitter()).isNull();

            first.close();
            second.poll();
            long next = standby.verifiedHeldEpoch().orElseThrow();
            assertThat(next).isGreaterThan(epoch);
            assertThat(observations.poll(5, TimeUnit.SECONDS)).isEqualTo(next);
            assertThat(observations).isEmpty();
        }
    }

    @Test
    void electionPinsExactlyOneRegisteredProcessAfterAdmission() {
        var observations = new AtomicInteger();
        var lease = new InMemoryDistributedLease();
        var election = MaintenanceLeaderElection.afterRegistration(lease, () -> {
            int n = observations.incrementAndGet();
            if (n == 1) throw new IllegalStateException("not yet registered");
            return "registered-" + n;
        });
        assertThat(observations).hasValue(0);
        assertThatThrownBy(election::tryAcquireOrRenew).isInstanceOf(IllegalStateException.class);
        assertThat(lease.currentHolder("maintenance-control")).isEmpty();
        long epoch = election.acquireOrRenewEpoch().orElseThrow();
        assertThat(election.holderId()).isEqualTo("registered-2");
        assertThat(election.renewHeldEpoch(epoch)).isTrue();
        assertThat(election.verifiedHeldEpoch()).hasValue(epoch);
        assertThat(election.release()).isTrue();
        assertThat(observations).hasValue(2);
    }

    @Test
    void independentTableTermsSelectConcurrentlyWithoutSharingAProcessLock() throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(2);
        var release = new java.util.concurrent.CountDownLatch(1);
        var lease = MetaLeadershipLease.tables(budget -> {
            entered.countDown();
            try {
                assertThat(release.await(budget.remainingNanos(), TimeUnit.NANOSECONDS)).isTrue();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            }
            throw new IllegalStateException("Selection stopped");
        });
        var pool = Executors.newFixedThreadPool(2);
        try {
            Runnable check = () -> assertThatThrownBy(() -> lease.currentHolder(
                    "table-maintenance:" + java.util.UUID.randomUUID()))
                    .isInstanceOf(IllegalStateException.class).hasMessage("Selection stopped");
            var first = pool.submit(check);
            var second = pool.submit(check);
            assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
            release.countDown();
            first.get(2, TimeUnit.SECONDS);
            second.get(2, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    @Test
    void maintenanceAuthorityCannotServeTableOrFileLeases() {
        var lease = MetaLeadershipLease.maintenance(workflow -> {
            throw new AssertionError("Unexpected execution group lookup");
        });
        for (String key : java.util.List.of("table-maintenance:42", "coordinator_leader")) {
            assertThatThrownBy(() -> lease.currentHolder(key)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> lease.tryAcquire(key, "foreign", Duration.ofSeconds(1)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> lease.tryRenew(key, "foreign", 1, Duration.ofSeconds(1)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> lease.release(key, "foreign", 1)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void maintenanceLeadershipIsIndependentAndTransfersAfterRelease() {
        var lease = new InMemoryDistributedLease();
        var firstListener = new RecordingListener();
        var secondListener = new RecordingListener();
        var first = bootstrap(lease, "maintenance-a", firstListener);
        var second = bootstrap(lease, "maintenance-b", secondListener);
        try {
            first.poll();
            second.poll();

            assertThat(first.isLeader()).isTrue();
            assertThat(first.activeEpoch()).isPositive();
            assertThat(second.isLeader()).isFalse();
            assertThat(firstListener.elected).hasValue(1);
            assertThat(secondListener.elected).hasValue(0);

            first.close();
            second.poll();

            assertThat(firstListener.lost).hasValue(1);
            assertThat(second.isLeader()).isTrue();
            assertThat(secondListener.elected).hasValue(1);
        } finally {
            first.close();
            second.close();
        }
    }

    @Test
    void repeatedPollRenewsWithoutRepeatingLifecycleCallback() {
        var lease = new InMemoryDistributedLease();
        var listener = new RecordingListener();
        var bootstrap = bootstrap(lease, "maintenance-a", listener);
        try {
            bootstrap.poll();
            bootstrap.poll();
            bootstrap.poll();

            assertThat(listener.elected).hasValue(1);
            assertThat(listener.lost).hasValue(0);
            assertThat(bootstrap.activeEpoch()).isPositive();
        } finally {
            bootstrap.close();
        }
    }

    @Test
    void closeReleasesLeaseEvenWhenDemotionCallbackFails() {
        var lease = new InMemoryDistributedLease();
        MaintenanceLeadershipListener failingListener = new MaintenanceLeadershipListener() {
            @Override
            public void onLeaderElected() {
            }

            @Override
            public void onLeadershipLost() {
                throw new IllegalStateException("stop failed");
            }
        };
        var first = bootstrap(lease, "maintenance-a", failingListener);
        var secondListener = new RecordingListener();
        var second = bootstrap(lease, "maintenance-b", secondListener);
        try {
            first.poll();

            assertThatThrownBy(first::close)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("stop failed");

            // The failed local callback must never strand the distributed lease.
            second.poll();
            assertThat(second.isLeader()).isTrue();
            assertThat(secondListener.elected).hasValue(1);
        } finally {
            first.close();
            second.close();
        }
    }

    @Test
    void renewalFailureDemotesBeforeReturningAndSuccessfulRenewalReactivates() {
        var lease = new FailingRenewalLease();
        var listener = new RecordingListener();
        try (var bootstrap = bootstrap(lease, "maintenance-a", listener)) {
            bootstrap.poll();
            lease.failRenewal = true;
            assertThatThrownBy(bootstrap::poll).hasMessage("lease backend unavailable");
            assertThat(bootstrap.isLeader()).isFalse();
            assertThat(bootstrap.activeEpoch()).isZero();
            assertThat(listener.lost).hasValue(1);
            lease.failRenewal = false;
            bootstrap.poll();
            assertThat(bootstrap.isLeader()).isTrue();
            assertThat(listener.elected).hasValue(2);
        }
    }

    @Test
    void failedActivationStopsPartiallyStartedSubsystems() {
        var stopped = new AtomicInteger();
        var listener = new MaintenanceLeadershipListener() {
            @Override public void onLeaderElected() {
                throw new IllegalStateException("activation failed after starting a subsystem");
            }
            @Override public void onLeadershipLost() { stopped.incrementAndGet(); }
        };
        try (var bootstrap = bootstrap(new InMemoryDistributedLease(), "maintenance-a", listener)) {
            assertThatThrownBy(bootstrap::poll).hasMessage("activation failed after starting a subsystem");
            assertThat(bootstrap.isLeader()).isFalse();
            assertThat(bootstrap.activeEpoch()).isZero();
            assertThat(stopped).hasValue(1);
        }
    }

    @Test
    void aNewBackendEpochDemotesAndReactivatesTheLocalSubsystems() {
        var lease = new InMemoryDistributedLease();
        var listener = new RecordingListener();
        try (var bootstrap = bootstrap(lease, "maintenance-a", listener)) {
            bootstrap.poll();
            long previous = bootstrap.activeEpoch();
            assertThat(lease.release("maintenance-control", "maintenance-a", previous)).isTrue();
            bootstrap.poll();
            assertThat(bootstrap.activeEpoch()).isGreaterThan(previous);
            assertThat(listener.lost).hasValue(1);
            assertThat(listener.elected).hasValue(2);
        }
    }

    @Test
    void closePreservesDemotionFailureAndUnknownReleaseAsSuppressed() {
        var lease = new FailingRenewalLease();
        var lifecycle = bootstrap(lease, "owner", new MaintenanceLeadershipListener() {
            @Override public void onLeaderElected() {}
            @Override public void onLeadershipLost() { throw new IllegalStateException("demotion failed"); }
        });
        lifecycle.poll();
        lease.failRelease = true;
        assertThatThrownBy(lifecycle::close).hasMessage("demotion failed")
                .satisfies(f -> assertThat(f.getSuppressed()).singleElement()
                        .satisfies(suppressed -> assertThat(suppressed).hasMessage("release outcome unknown")));
        assertThat(lifecycle.isLeader()).isFalse();
        assertThat(lifecycle.activeEpoch()).isZero();
        lifecycle.close();
    }

    private static MaintenanceLeadershipBootstrap bootstrap(
            DistributedLease lease, String owner,
            MaintenanceLeadershipListener listener) {
        return new MaintenanceLeadershipBootstrap(
                new MaintenanceLeaderElection(lease, owner), listener,
                Duration.ofSeconds(1), Executors.newSingleThreadScheduledExecutor());
    }

    private static final class RecordingListener implements MaintenanceLeadershipListener {
        private final AtomicInteger elected = new AtomicInteger();
        private final AtomicInteger lost = new AtomicInteger();

        @Override
        public void onLeaderElected() {
            elected.incrementAndGet();
        }

        @Override
        public void onLeadershipLost() {
            lost.incrementAndGet();
        }
    }

    private static final class FailingRenewalLease implements DistributedLease {
        private final InMemoryDistributedLease delegate = new InMemoryDistributedLease();
        private boolean failRenewal;
        private boolean failRelease;
        @Override public Optional<LeaseEntry> tryAcquire(String key, String holder, Duration duration) {
            return delegate.tryAcquire(key, holder, duration);
        }
        @Override public boolean tryRenew(String key, String holder, long epoch, Duration duration) {
            if (failRenewal) throw new IllegalStateException("lease backend unavailable");
            return delegate.tryRenew(key, holder, epoch, duration);
        }
        @Override public boolean release(String key, String holder, long epoch) {
            if (failRelease) throw new IllegalStateException("release outcome unknown");
            return delegate.release(key, holder, epoch);
        }
        @Override public Optional<LeaseEntry> currentHolder(String key) { return delegate.currentHolder(key); }
    }
}
