package org.pangrova.coordinator.coordination;

import org.junit.jupiter.api.Test;
import org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Proves bulk renewal count changes do not fence live queries during concurrent admission. */
class QueryOwnershipRegistryRenewalTest {

    private static final String OWNER = "coordinator-1";
    private static final String INCARNATION = "incarnation-1";

    @Test
    void acquisitionDuringRenewalDoesNotDemoteTheCoordinator() {
        var store = new HookedAnchorStore();
        var registry = new QueryOwnershipRegistry(10, Duration.ofSeconds(30), store);
        assertThat(registry.acquire("first", OWNER, INCARNATION)).isTrue();
        store.beforeRenew = () -> assertThat(registry.acquire("second", OWNER, INCARNATION)).isTrue();

        assertThat(registry.renewOwned(OWNER, INCARNATION)).isTrue();
        assertThat(registry.localAnchor("first")).isPresent();
        assertThat(registry.localAnchor("second")).isPresent();
    }

    @Test
    void completedQueryDuringRenewalDoesNotDemoteTheCoordinator() {
        var store = new HookedAnchorStore();
        var registry = new QueryOwnershipRegistry(10, Duration.ofSeconds(30), store);
        assertThat(registry.acquire("finished", OWNER, INCARNATION)).isTrue();
        store.beforeRenew = () -> assertThat(registry.release("finished", OWNER, INCARNATION)).isTrue();

        assertThat(registry.renewOwned(OWNER, INCARNATION)).isTrue();
        assertThat(registry.localAnchor("finished")).isEmpty();
    }

    @Test
    void genuinelyLostAnchorStillDemotesTheCoordinator() {
        var store = new HookedAnchorStore();
        var registry = new QueryOwnershipRegistry(10, Duration.ofSeconds(30), store);
        assertThat(registry.acquire("stolen", OWNER, INCARNATION)).isTrue();
        ExecutionAnchor anchor = registry.localAnchor("stolen").orElseThrow();
        store.beforeRenew = () -> assertThat(store.delegate.yield(anchor)).isTrue();

        assertThat(registry.renewOwned(OWNER, INCARNATION)).isFalse();
        assertThat(registry.localAnchor("stolen")).isEmpty();
        registry.releaseLocallyDrainedQuery(anchor, Optional.empty());
        assertThat(store.localDrain).isEqualTo(anchor);
    }

    @Test
    void renewedOriginalLeaseRemainsCurrentPastTheInitiallyAdoptedDeadline() {
        var clock = new AdjustableClock();
        var store = new InMemoryExecutionAnchorStore(clock);
        var duration = Duration.ofSeconds(30);
        var registry = new QueryOwnershipRegistry(10, duration, store);
        assertThat(registry.acquire("query", OWNER, INCARNATION)).isTrue();
        var initial = registry.localAnchor("query").orElseThrow();

        clock.advance(Duration.ofSeconds(20));
        assertThat(registry.renewOwned(OWNER, INCARNATION)).isTrue();
        clock.advance(Duration.ofSeconds(15));
        var renewed = registry.localAnchor("query").orElseThrow();
        assertThat(initial.expiresAt()).isBefore(clock.instant());
        assertThat(renewed.expiresAt()).isAfter(clock.instant());
        assertThat(renewed.ownerId()).isEqualTo(initial.ownerId());
        assertThat(renewed.ownerIncarnation()).isEqualTo(initial.ownerIncarnation());
        assertThat(renewed.fencingToken()).isEqualTo(initial.fencingToken());
        assertThat(registry.isDurablyCurrent("query", initial.fencingToken())).isTrue();

        clock.advance(duration);
        assertThat(registry.isDurablyCurrent("query", initial.fencingToken())).isFalse();
        var replacement = store.tryAcquire("query", "new-owner", "new-incarnation", duration).orElseThrow();
        assertThat(replacement.fencingToken()).isGreaterThan(initial.fencingToken());
        assertThat(registry.isDurablyCurrent("query", initial.fencingToken())).isFalse();
    }

    private static final class AdjustableClock extends Clock {
        private Instant now = Instant.parse("2026-09-07T00:00:00Z");

        private void advance(Duration duration) { now = now.plus(duration); }

        @Override public ZoneId getZone() { return ZoneOffset.UTC; }

        @Override public Clock withZone(ZoneId zone) { return Clock.fixed(now, zone); }

        @Override public Instant instant() { return now; }
    }

    @Test
    void retiringFenceIsExcludedWhileDurableReleaseReturns() throws Exception {
        var store = new HookedAnchorStore();
        var registry = new QueryOwnershipRegistry(10, Duration.ofSeconds(30), store);
        assertThat(registry.acquire("finishing", OWNER, INCARNATION)).isTrue();
        var durableReleaseDone = new CountDownLatch(1);
        var allowReleaseReturn = new CountDownLatch(1);
        var renewalStarted = new CountDownLatch(1);
        store.afterRelease = () -> {
            durableReleaseDone.countDown();
            await(allowReleaseReturn);
        };

        var executor = Executors.newFixedThreadPool(2);
        try {
            var release = executor.submit(() -> registry.release("finishing", OWNER, INCARNATION));
            await(durableReleaseDone);
            var renewal = executor.submit(() -> {
                renewalStarted.countDown();
                return registry.renewOwned(OWNER, INCARNATION);
            });
            await(renewalStarted);
            assertThat(renewal.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(registry.localAnchor("finishing")).isEmpty();
            assertThat(store.current("finishing")).isEmpty();
            allowReleaseReturn.countDown();
            assertThat(release.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(renewal.get(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            allowReleaseReturn.countDown();
            executor.shutdownNow();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting for renewal interleaving", e);
        }
    }

    private static final class HookedAnchorStore implements ExecutionAnchorStore {
        private final InMemoryExecutionAnchorStore delegate = new InMemoryExecutionAnchorStore();
        private Runnable beforeRenew = () -> { };
        private Runnable afterRelease = () -> { };
        private ExecutionAnchor localDrain;

        @Override
        public boolean releaseLocallyDrainedQuery(ExecutionAnchor anchor) {
            localDrain = anchor;
            return false;
        }

        @Override
        public Optional<ExecutionAnchor> tryAcquire(
                String executionId, String ownerId, String ownerIncarnation, Duration leaseDuration) {
            return delegate.tryAcquire(executionId, ownerId, ownerIncarnation, leaseDuration);
        }

        @Override
        public List<ExecutionAnchor> renewOwned(String ownerId, String ownerIncarnation, Duration leaseDuration) {
            beforeRenew.run();
            return delegate.renewOwned(ownerId, ownerIncarnation, leaseDuration);
        }

        @Override
        public boolean release(ExecutionAnchor anchor) {
            boolean released = delegate.release(anchor);
            afterRelease.run();
            return released;
        }

        @Override
        public boolean yield(ExecutionAnchor anchor) {
            return delegate.yield(anchor);
        }

        @Override
        public int yieldOwned(String ownerId, String ownerIncarnation) {
            return delegate.yieldOwned(ownerId, ownerIncarnation);
        }

        @Override
        public List<ExecutionAnchor> claimExpired(
                String newOwnerId, String newOwnerIncarnation, Duration leaseDuration, int maxBatchSize) {
            return delegate.claimExpired(newOwnerId, newOwnerIncarnation, leaseDuration, maxBatchSize);
        }

        @Override
        public boolean isQueryRetired(String executionId) {
            return delegate.isQueryRetired(executionId);
        }

        @Override
        public Optional<ExecutionAnchor> current(String executionId) {
            return delegate.current(executionId);
        }
    }
}
