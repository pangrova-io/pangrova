package org.pangrova.coordinator.coordination;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.pangrova.coordination.api.membership.CoordinatorSnapshot;
import org.pangrova.persistence.coordination.memory.membership.InMemoryCoordinatorRegistry;
import org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies that the HA consumer retains the token issued by its independent lease provider. */
class LeaseEpochRenewalTest {
    private static final String HOLDER_A = "coordinator-A";

    private static final String CONTROL = "coordinator_leader";

    @Test
    void liveTermCannotBeClaimedByAnotherIncarnationOfTheSameLogicalId() {
        var lease = new InMemoryDistributedLease(Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        var anchors = new InMemoryExecutionAnchorStore();
        try (var first = authority("first", anchors);
                var second = authority("second", anchors);
                var leader = process(first, lease);
                var candidate = process(second, lease)) {
            assertThat(leader.tryBecomeLeader(HOLDER_A)).isTrue();
            var before = lease.currentHolder(CONTROL).orElseThrow();
            assertThat(candidate.tryBecomeLeader(HOLDER_A)).isFalse();
            assertThat(candidate.isLeader(HOLDER_A)).isFalse();
            assertThat(candidate.renewLease(HOLDER_A)).isFalse();
            assertThat(candidate.stepDown(HOLDER_A)).isFalse();
            assertThat(lease.currentHolder(CONTROL)).contains(before);
        }
    }

    @Test
    void contenderCannotRenewTheIncumbentGrant() {
        var clock = new ElectionClock();
        var lease = new InMemoryDistributedLease(clock);
        var anchors = new InMemoryExecutionAnchorStore();
        try (var first = authority("first", anchors);
                var second = authority("second", anchors);
                var leader = process(first, lease);
                var contender = process(second, lease)) {
            assertThat(leader.tryBecomeLeader(HOLDER_A)).isTrue();
            var before = lease.currentHolder(CONTROL).orElseThrow();
            contender.tryBecomeLeader(HOLDER_A);
            clock.now.set(before.expiresAt().minusMillis(1));
            assertThat(contender.renewLease(HOLDER_A)).isFalse();
            assertThat(lease.currentHolder(CONTROL)).contains(before);
        }
    }

    @Test
    void closingAContenderCannotReleaseTheIncumbentGrant() {
        var lease = new InMemoryDistributedLease(Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        var anchors = new InMemoryExecutionAnchorStore();
        try (var first = authority("first", anchors);
                var second = authority("second", anchors);
                var leader = process(first, lease)) {
            assertThat(leader.tryBecomeLeader(HOLDER_A)).isTrue();
            var before = lease.currentHolder(CONTROL).orElseThrow();
            try (var contender = process(second, lease)) {
                contender.tryBecomeLeader(HOLDER_A);
            }
            assertThat(lease.currentHolder(CONTROL)).contains(before);
        }
    }

    @Test
    void expiredTermCannotAuthorizeThePreviousProcessAfterSameIdTakeover() {
        var clock = new ElectionClock();
        var lease = new InMemoryDistributedLease(clock);
        var anchors = new InMemoryExecutionAnchorStore();
        try (var first = authority("first", anchors);
                var second = authority("second", anchors);
                var leader = process(first, lease);
                var replacement = process(second, lease)) {
            assertThat(leader.tryBecomeLeader(HOLDER_A)).isTrue();
            var before = lease.currentHolder(CONTROL).orElseThrow();
            clock.now.set(before.expiresAt());
            assertThat(replacement.tryBecomeLeader(HOLDER_A)).isTrue();
            var after = lease.currentHolder(CONTROL).orElseThrow();
            assertThat(after.epoch()).isGreaterThan(before.epoch());
            assertThat(leader.renewLease(HOLDER_A)).isFalse();
            assertThat(leader.stepDown(HOLDER_A)).isFalse();
            assertThat(lease.currentHolder(CONTROL)).contains(after);
            assertThat(leader.isLeader(HOLDER_A)).isFalse();
            assertThat(replacement.isLeader(HOLDER_A)).isTrue();
        }
    }

    @Test
    void differentOwnersCannotShareAnIncarnationOrPresentTheStoredHolderAsTheirName() {
        var lease = new InMemoryDistributedLease();
        var anchors = new InMemoryExecutionAnchorStore();
        try (var first = authority("shared", anchors);
                var second = new CoordinatorExecutionAuthority(anchors, "other", "shared", Duration.ofSeconds(30));
                var leader = process(first, lease);
                var contender = process(second, lease);
                var unbound = new HighAvailabilityCoordinationService(lease, anchors)) {
            assertThat(leader.tryBecomeLeader(HOLDER_A)).isTrue();
            var before = lease.currentHolder(CONTROL).orElseThrow();
            assertThat(contender.tryBecomeLeader("other")).isFalse();
            assertThat(contender.tryBecomeLeader(HOLDER_A)).isFalse();
            assertThat(contender.isLeader(HOLDER_A)).isFalse();
            assertThat(contender.renewLease(HOLDER_A)).isFalse();
            assertThat(contender.stepDown(HOLDER_A)).isFalse();
            assertThat(contender.getLeaderId()).isEqualTo(HOLDER_A);
            assertThat(unbound.tryBecomeLeader(before.holderId())).isFalse();
            assertThat(lease.currentHolder(CONTROL)).contains(before);
            assertThat(leader.renewLease(HOLDER_A)).isTrue();
            assertThat(leader.stepDown(HOLDER_A)).isTrue();
            assertThat(contender.tryBecomeLeader("other")).isTrue();
            assertThat(contender.getCurrentEpoch()).isGreaterThan(before.epoch());
        }
    }

    @Test
    void processBoundElectionNeverAdoptsAnUnboundLogicalGrant() {
        var lease = new InMemoryDistributedLease();
        var original = lease.tryAcquire(CONTROL, HOLDER_A, Duration.ofSeconds(30)).orElseThrow();
        try (var binding = authority("new", new InMemoryExecutionAnchorStore());
                var candidate = process(binding, lease)) {
            assertThat(candidate.getActiveLeaderEpoch()).isZero();
            assertThat(candidate.isCurrentControlTerm()).isFalse();
            assertThat(candidate.getLeaderId()).isNull();
            assertThat(candidate.tryBecomeLeader(HOLDER_A)).isFalse();
            assertThat(candidate.renewLease(HOLDER_A)).isFalse();
            assertThat(candidate.stepDown(HOLDER_A)).isFalse();
            assertThat(candidate.isLeader(HOLDER_A)).isFalse();
        }
        assertThat(lease.currentHolder(CONTROL)).contains(original);
    }

    @Test
    void sameEpochAndLogicalNameWithAReplacementRegistrationCannotRedirectOrRenew() {
        var lease = new InMemoryDistributedLease();
        var anchors = new InMemoryExecutionAnchorStore();
        var registry = new InMemoryCoordinatorRegistry();
        try (var first = authority("original", anchors);
                var leader = new HighAvailabilityCoordinationService(lease, anchors)) {
            leader.bindExecutionAuthority(first);
            leader.setCoordinatorRegistry(registry, "local", 8080);
            leader.start(HOLDER_A);
            var registered = leader.currentLeaderRegistration().orElseThrow();
            assertThat(registered.coordinatorId()).isEqualTo(HOLDER_A);
            assertThat(registered.incarnation()).isEqualTo("original");
            assertThat(leader.isLeader(HOLDER_A)).isTrue();
            var previous = lease.currentHolder(CONTROL).orElseThrow();
            long now = System.currentTimeMillis();
            registry.register(new CoordinatorSnapshot(HOLDER_A, "replacement", 9090, "LEADER",
                    previous.epoch(), now, now, -1, "replacement"));
            assertThat(leader.currentLeaderRegistration()).isEmpty();
            assertThat(leader.isLeader(HOLDER_A)).isFalse();
            assertThat(leader.renewLease(HOLDER_A)).isFalse();
            assertThat(leader.tryBecomeLeader(HOLDER_A)).isFalse();
            assertThat(lease.currentHolder(CONTROL)).contains(previous);
        }
    }

    @Test
    void directElectionCannotUseAProcessHolderAsALogicalName() {
        var lease = new InMemoryDistributedLease();
        try (var binding = authority("local", new InMemoryExecutionAnchorStore());
                var leader = process(binding, lease)) {
            assertThat(leader.tryBecomeLeader(HOLDER_A)).isTrue();
            var held = lease.currentHolder(CONTROL).orElseThrow();
            var unbound = new LeaseBackedLeaderElection(lease);
            assertThat(unbound.tryAcquire(held.holderId(), 30000)).isEmpty();
            assertThat(unbound.tryRenew(held.holderId(), held.epoch(), 30000)).isFalse();
            assertThat(unbound.release(held.holderId(), held.epoch())).isFalse();
            assertThat(lease.currentHolder(CONTROL)).contains(held);
            assertThat(leader.stepDown(HOLDER_A)).isTrue();
            assertThat(unbound.tryAcquire(held.holderId(), 30000)).isEmpty();
            assertThat(lease.currentHolder(CONTROL)).isEmpty();
        }
    }

    private static CoordinatorExecutionAuthority authority(String incarnation, InMemoryExecutionAnchorStore anchors) {
        return new CoordinatorExecutionAuthority(anchors, HOLDER_A, incarnation, Duration.ofSeconds(30));
    }

    private static HighAvailabilityCoordinationService process(CoordinatorExecutionAuthority authority,
            InMemoryDistributedLease lease) {
        return HighAvailabilityCoordinationService.withExternalMembership(authority, java.util.Optional.of(lease), null);
    }

    private static final class ElectionClock extends Clock {
        private final AtomicReference<Instant> now = new AtomicReference<>(Instant.EPOCH);

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return Clock.fixed(instant(), zone);
        }

        @Override
        public Instant instant() {
            return now.get();
        }
    }

    @Test
    void restartingHolderRefreshesTheExistingEpochBeforePublishingLeadership() {
        var now = java.time.Instant.parse("2026-12-01T00:00:00Z");
        var lease = new InMemoryDistributedLease(java.time.Clock.fixed(now, java.time.ZoneOffset.UTC));
        var original = lease.tryAcquire("coordinator_leader", HOLDER_A, java.time.Duration.ofMillis(1)).orElseThrow();
        var service = new HighAvailabilityCoordinationService(lease,
                new HighAvailabilityCoordinationService.CoordinationConfig(30_000, 10_000),
                new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        var observed = new java.util.concurrent.atomic.AtomicReference<org.pangrova.coordination.api.lease.LeaseEntry>();
        service.onFailover(id -> observed.set(lease.currentHolder(original.leaseKey()).orElseThrow()));
        try {
            assertThat(service.tryBecomeLeader(HOLDER_A)).isTrue();
            assertThat(observed.get().epoch()).isEqualTo(original.epoch());
            assertThat(observed.get().expiresAt()).isEqualTo(now.plusSeconds(30));
        } finally {
            service.close();
        }
    }

    @Test
    void highAvailabilityServiceUsesIssuedEpoch() {
        InMemoryDistributedLease lease = new InMemoryDistributedLease();
        var service = new HighAvailabilityCoordinationService(
                lease,
                new HighAvailabilityCoordinationService.CoordinationConfig(
                        30_000, 10_000), new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        try {
            assertThat(service.tryBecomeLeader(HOLDER_A)).isTrue();
            assertThat(service.getCurrentEpoch()).isEqualTo(1);
            assertThat(service.renewLease(HOLDER_A)).isTrue();
            assertThat(service.getCurrentEpoch()).isEqualTo(1);
        } finally {
            service.close();
        }
    }
}
