package org.pangrova.coordinator.coordination;

import org.junit.jupiter.api.Test;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class CoordinatorExecutionAuthorityIntegrationTest {
    @Test
    void controlLeaseIsReentrantOnlyForTheExactProcessUntilItsRelease() throws Exception {
        var anchors = new InMemoryExecutionAnchorStore();
        Duration ttl = Duration.ofMinutes(2);
        var lease = new InMemoryDistributedLease();
        var standby = lease;
        try (var first = new CoordinatorExecutionAuthority(anchors, "node", "a", ttl);
                var next = new CoordinatorExecutionAuthority(anchors, "node", "b", ttl);
                var peer = new CoordinatorExecutionAuthority(anchors, "peer", "a", ttl);
                var leader = HighAvailabilityCoordinationService.withExternalMembership(first, Optional.of(lease), null);
                var restarted = HighAvailabilityCoordinationService.withExternalMembership(next, Optional.of(standby), null);
                var other = HighAvailabilityCoordinationService.withExternalMembership(peer, Optional.of(standby), null)) {
            assertThat(leader.tryBecomeLeader("node")).isTrue();
            var original = lease.currentHolder("coordinator_leader").orElseThrow();
            assertThat(restarted.tryBecomeLeader("node")).isFalse();
            assertThat(other.tryBecomeLeader("peer")).isFalse();
            assertThat(restarted.renewLease("node")).isFalse();
            assertThat(restarted.stepDown("node")).isFalse();
            assertThat(standby.currentHolder(original.leaseKey())).contains(original);
            assertThat(leader.tryBecomeLeader("node")).isTrue();
            assertThat(leader.getCurrentEpoch()).isEqualTo(original.epoch());
            assertThat(leader.stepDown("node")).isTrue();
            assertThat(restarted.tryBecomeLeader("node")).isTrue();
            var replacement = standby.currentHolder(original.leaseKey()).orElseThrow();
            assertThat(replacement.epoch()).isGreaterThan(original.epoch());
            assertThat(replacement.holderId()).isNotEqualTo(original.holderId());
            assertThat(lease.tryRenew(original.leaseKey(), original.holderId(), replacement.epoch(), ttl)).isFalse();
            assertThat(lease.release(original.leaseKey(), original.holderId(), replacement.epoch())).isFalse();
            assertThat(standby.currentHolder(original.leaseKey())).contains(replacement);
        }
        assertThat(lease.currentHolder("coordinator_leader")).isEmpty();
    }

    @Test
    void authoritativeReadUsesSharedBackendRatherThanLocalQueryCache() throws Exception {
        var store = new InMemoryExecutionAnchorStore();
        var peerStore = store;
        var lease = Duration.ofMinutes(2);
        try (var authority = new CoordinatorExecutionAuthority(store, "reader", "reader-boot", lease);
                var ha = new HighAvailabilityCoordinationService(new InMemoryDistributedLease(), store)) {
            ha.bindExecutionAuthority(authority);
            assertThat(ha.currentDurableExecutionAnchor("remote-query")).isEmpty();
            var old = peerStore.tryAcquire("remote-query", "peer", "peer-boot", lease).orElseThrow();
            assertThat(ha.currentDurableExecutionAnchor("remote-query")).contains(old);
            assertThatThrownBy(() -> ha.requireExecutionAnchor("remote-query"))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(ha.validateDurableExecutionToken("remote-query", old.fencingToken())).isTrue();
            assertThat(peerStore.yield(old)).isTrue();
            assertThat(ha.currentDurableExecutionAnchor("remote-query")).isEmpty();
            var next = peerStore.claimExpired("replacement", "new-boot", lease, 1).get(0);
            assertThat(next.fencingToken()).isGreaterThan(old.fencingToken());
            assertThat(ha.currentDurableExecutionAnchor("remote-query")).contains(next);
            assertThat(ha.validateDurableExecutionToken("remote-query", old.fencingToken())).isFalse();
            assertThat(ha.validateDurableExecutionToken("remote-query", next.fencingToken())).isTrue();
            assertThat(peerStore.release(next)).isTrue();
            assertThat(ha.currentDurableExecutionAnchor("remote-query")).isEmpty();
        }
    }

    @Test
    void freshStageRetirementUsesSelectedBackendAndCannotAdoptOrReleaseOtherOwner() throws Exception {
        var backend = new InMemoryExecutionAnchorStore();
        var peer = backend;
        Duration leaseDuration = Duration.ofSeconds(30);
        try (var authority = new CoordinatorExecutionAuthority(backend, "local", "local-process",
                    Duration.ofMinutes(2));
                var ha = new HighAvailabilityCoordinationService(new InMemoryDistributedLease(), backend)) {
            ha.bindExecutionAuthority(authority);
            ha.start("local");
            assertThat(ha.acquireQueryOwnership("stage-cached", "local")).isTrue();
            var cached = ha.requireExecutionAnchor("stage-cached");
            assertThat(ha.acquireFreshExecution(cached.executionId(), "local", leaseDuration)).isEmpty();
            assertThat(backend.current(cached.executionId())).contains(cached);
            assertThat(ha.releaseQueryOwnership(cached.executionId(), "local")).isTrue();
            assertThatThrownBy(() -> ha.acquireFreshExecution("stage-new", "other", leaseDuration))
                    .isInstanceOf(IllegalStateException.class);
            try (var fresh = ha.acquireFreshExecution("stage-new", "local", leaseDuration).orElseThrow()) {
                var original = fresh.anchor();
                assertThat(Duration.between(original.acquiredAt(), original.expiresAt())).isEqualTo(leaseDuration);
                assertThat(peer.current(original.executionId())).contains(original);
                assertThatThrownBy(() -> ha.requireExecutionAnchor(original.executionId()))
                        .isInstanceOf(IllegalStateException.class);
                assertThat(ha.acquireFreshExecution(original.executionId(), "local", leaseDuration)).isEmpty();
                assertThat(peer.tryAcquire(original.executionId(), "other", "peer-process", leaseDuration)).isEmpty();
                // A displaced token's exact release must not change the newly acquired predecessor owner.
                assertThat(authority.yield(original)).isTrue();
                var successor = peer.tryAcquire(original.executionId(), "other", "peer-process", leaseDuration)
                        .orElseThrow();
                assertThat(successor.fencingToken()).isGreaterThan(original.fencingToken());
                fresh.close();
                assertThat(peer.current(original.executionId())).contains(successor);
                assertThat(peer.release(successor)).isTrue();
            }
            try (var fresh = ha.acquireFreshExecution("stage-clean", "local", leaseDuration).orElseThrow()) {
                assertThat(peer.current("stage-clean")).contains(fresh.anchor());
            }
            assertThat(peer.current("stage-clean")).isEmpty();
            var stageId = java.util.UUID.randomUUID();
            var stage = "stage-import:" + stageId;
            try (var observed = ha.acquireFreshExecution(stage, "local", leaseDuration).orElseThrow()) {
                assertThatThrownBy(() -> observed.yieldStageParent(java.util.UUID.randomUUID()))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThat(peer.current(stage)).contains(observed.anchor());
                observed.yieldStageParent(stageId);
                assertThat(peer.current(stage)).isEmpty();
                var replay = peer.tryAcquire(stage, "other", "peer-process", leaseDuration).orElseThrow();
                assertThat(replay.fencingToken()).isGreaterThan(observed.anchor().fencingToken());
                observed.close();
                assertThat(peer.current(stage)).contains(replay);
            }
        }
    }

    @Test
    void freshExecutionRequiresBoundAuthorityInsteadOfMemoryFallback() {
        try (var ha = new HighAvailabilityCoordinationService(new InMemoryDistributedLease(),
                new InMemoryExecutionAnchorStore())) {
            assertThatThrownBy(() -> ha.acquireFreshExecution("stage-new", "local", Duration.ofSeconds(30)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("bound process authority");
        }
    }

    @Test
    void freshAuthorityRejectsUnrelatedReturnedExecutionBeforeWork() {
        var memory = new InMemoryExecutionAnchorStore();
        var backend = (org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore)
                java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class<?>[]{org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore.class},
                        (proxy, method, args) -> {
                            if ("tryAcquire".equals(method.getName())) {
                                var now = java.time.Instant.now();
                                return Optional.of(new org.pangrova.execution.api.ownership.ExecutionAnchor(
                                        "unrelated", "local", "process", 1L, now, now.plusSeconds(30)));
                            }
                            return method.invoke(memory, args);
                        });
        try (var authority = new CoordinatorExecutionAuthority(backend, "local", "process", Duration.ofMinutes(2));
                var ha = new HighAvailabilityCoordinationService(new InMemoryDistributedLease(), backend)) {
            ha.bindExecutionAuthority(authority);
            assertThatThrownBy(() -> ha.acquireFreshExecution("stage", "local", Duration.ofSeconds(30)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("different execution");
        }
    }

    @Test
    void authoritativeReadPropagatesUnavailableBackendRatherThanReportingAbsent() {
        var clock = new AuthorityClock();
        var store = new InMemoryExecutionAnchorStore(clock);
        store.tryAcquire("remote-query", "peer", "boot", Duration.ofMinutes(2)).orElseThrow();
        try (var ha = new HighAvailabilityCoordinationService(new InMemoryDistributedLease(), store)) {
            clock.unavailable = new IOException("authoritative time unavailable");
            assertThatThrownBy(() -> ha.currentDurableExecutionAnchor("remote-query"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasCause(clock.unavailable);
        }
    }

    @Test
    void interruptedCloseRetainsBlockedRenewalAndRetriesOnlyAfterStorageExit() throws Exception {
        var clock = new AuthorityClock();
        var backend = new InMemoryExecutionAnchorStore(clock);
        var authority = new CoordinatorExecutionAuthority(backend, "join-node", "join-process", Duration.ofSeconds(6));
        var anchor = authority.acquire("locked-renewal").orElseThrow();
        try {
            clock.read.lock();
            try {
                await().atMost(Duration.ofSeconds(5)).until(clock.read::hasQueuedThreads);
                Thread.currentThread().interrupt();
                try {
                    assertThatThrownBy(authority::close).isInstanceOf(IllegalStateException.class)
                            .hasMessageContaining("Interrupted");
                    assertThat(Thread.currentThread().isInterrupted()).isTrue();
                } finally { Thread.interrupted(); }
                assertThatThrownBy(() -> authority.acquire("late-new-job"))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("closed");
            } finally { clock.read.unlock(); }
            authority.close();
            authority.close();
            assertThat(backend.current(anchor.executionId())).isEmpty();
        } finally { authority.close(); }
    }

    /** Stop an actual renewal inside the store while the authority is closing. */
    private static final class AuthorityClock extends Clock {
        private final ReentrantLock read = new ReentrantLock();
        private volatile IOException unavailable;

        @Override
        public ZoneId getZone() {
            return java.time.ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return getZone().equals(zone) ? this : Clock.system(zone);
        }

        @Override
        public Instant instant() {
            read.lock();
            try {
                if (unavailable != null) throw new IllegalStateException(unavailable);
                return Instant.now();
            } finally {
                read.unlock();
            }
        }
    }

    @Test
    void maintenanceOnlyProcessRenewsTheRealBackendAndShutdownAllowsHigherTokenRecovery() throws Exception {
        var backend = new InMemoryExecutionAnchorStore();
        var maintenance = new CoordinatorExecutionAuthority(backend, "maintenance-node", "first-process",
                Duration.ofSeconds(2));
        var initial = maintenance.acquireNew("artifact:maintenance-owned-job").orElseThrow();
        try {
            assertThat(maintenance.acquireNew(initial.executionId())).isEmpty();
            assertThat(maintenance.acquire(initial.executionId()).orElseThrow().fencingToken()).isEqualTo(initial.fencingToken());
            // No QUERY role or HA election service exists. The shared backend lease must still advance.
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(backend.current(initial.executionId()).orElseThrow().expiresAt()).isAfter(initial.expiresAt()));
            assertThat(backend.tryAcquire(initial.executionId(), "maintenance-node", "restarted-process",
                    Duration.ofSeconds(2))).isEmpty();
        } finally {
            maintenance.close();
        }
        assertThat(backend.current(initial.executionId())).isEmpty();
        assertThatThrownBy(() -> maintenance.acquire(initial.executionId())).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");
        try (var restarted = new CoordinatorExecutionAuthority(backend, "maintenance-node", "restarted-process",
                Duration.ofSeconds(2))) {
            var recovered = restarted.acquire(initial.executionId()).orElseThrow();
            assertThat(recovered.fencingToken()).isGreaterThan(initial.fencingToken());
            assertThat(recovered.ownerIncarnation()).isEqualTo("restarted-process");
            assertThat(backend.release(initial)).isFalse();
            assertThat(restarted.release(recovered)).isTrue();
        }
    }

    @Test
    void queryHaAndPublicationShareOneBootstrapBackendAndProcessIncarnation() throws Exception {
        var backend = new InMemoryExecutionAnchorStore();
        try (var binding = new CoordinatorExecutionAuthority(backend, "node", "actual-process", Duration.ofSeconds(30));
                var ha = new HighAvailabilityCoordinationService(new InMemoryDistributedLease(), binding.backend())) {
            ha.bindExecutionAuthority(binding);
            ha.start("node");
            assertThat(ha.acquireQueryOwnership("shared-execution", "node")).isTrue();
            var queryAnchor = ha.requireExecutionAnchor("shared-execution");
            assertThat(binding.acquire("shared-execution")).contains(queryAnchor);
            assertThat(ha.getLocalIncarnation()).isEqualTo(binding.incarnation());
            assertThat(ha.acquireQueryOwnership("shared-execution", "node")).isTrue();
            assertThat(backend.current("shared-execution").orElseThrow().fencingToken()).isEqualTo(queryAnchor.fencingToken());
        }
    }

    @Test
    void maintenanceAuthorityWithoutBackendFailsClosedBeforeCreatingRenewalThreads() {
        assertThatThrownBy(() -> new CoordinatorExecutionAuthority(null, "maintenance", "real-process", Duration.ofSeconds(30)))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("durable execution backend");
    }
}
