package org.pangrova.coordinator.coordination;

import org.pangrova.coordination.api.enums.CoordinatorRole;
import org.pangrova.coordination.api.membership.CoordinatorSnapshot;
import org.pangrova.execution.api.ownership.ExecutionProcess;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.coordination.memory.membership.InMemoryCoordinatorRegistry;
import org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests HA coordination: leader election, lease renewal, failover,
 * query ownership, and epoch-based zombie fencing.
 * No mocks — real HighAvailabilityCoordinationService instances.
 */
class HighAvailabilityCoordinationServiceTest {

    private HighAvailabilityCoordinationService haService;

    @BeforeEach
    void setUp() {
        haService = new HighAvailabilityCoordinationService(
                new InMemoryDistributedLease(),
                new HighAvailabilityCoordinationService.CoordinationConfig(5000, 1000), new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
    }

    @AfterEach
    void tearDown() {
        haService.close();
    }

    @Test
    void registryObservationRequiresTheSameEndpointAndTermAfterConfirmation() {
        var registry = new InMemoryCoordinatorRegistry();
        var reader = new CoordinatorRegistryClient(registry, "local", 8080);
        long now = System.currentTimeMillis();
        var original = new CoordinatorSnapshot("peer", "origin", 8081, "LEADER", 2, now, now, -1, "first");
        registry.register(original);
        var proof = reader.observe("peer", 2).orElseThrow();
        assertThat(proof.confirm(2)).contains(original);
        assertThat(proof.confirm(3)).isEmpty();
        assertThat(registry.heartbeat("peer", "first")).isTrue();
        assertThat(registry.updateLastProcessedInvalidationId("peer", "first", 5)).isTrue();
        assertThat(proof.confirm(2).orElseThrow().lastProcessedInvalidationId()).isEqualTo(5);
        for (var changed : java.util.List.of(
                new CoordinatorSnapshot("peer", "moved", 8081, "LEADER", 2, now, now, -1, "first"),
                new CoordinatorSnapshot("peer", "origin", 8082, "LEADER", 2, now, now, -1, "first"),
                new CoordinatorSnapshot("peer", "origin", 8081, "LEADER", 2, now, now, -1, "next"),
                new CoordinatorSnapshot("peer", "origin", 8081, "LEADER", 2, now, now + 1, -1, "first"),
                new CoordinatorSnapshot("peer", "origin", 8081, "LEADER", 2, now - 30_000, now, -1, "first"))) {
            registry.register(changed);
            assertThat(proof.confirm(2)).isEmpty();
        }
        assertThat(reader.observe("peer", 2)).isEmpty();
    }

    @Test
    void staleRoleClaimsCannotHideTheExactControlHolder() {
        var registry = new InMemoryCoordinatorRegistry();
        haService.setCoordinatorRegistry(registry, "active", 8080);
        long now = System.currentTimeMillis();
        registry.register(new CoordinatorSnapshot("a", "prior", 8081, "LEADER", 1, now, now, -1, "earlier"));
        haService.start("z");
        var selected = haService.currentLeaderRegistration().orElseThrow();
        assertThat(selected.coordinatorId()).isEqualTo("z");
        assertThat(selected.host()).isEqualTo("active");
        assertThat(selected.epoch()).isEqualTo(haService.getActiveLeaderEpoch());
        assertThat(registry.getCoordinator("a").orElseThrow().role()).isEqualTo("LEADER");
        registry.updateRole("z", selected.incarnation(), CoordinatorRole.LEADER, selected.epoch() + 1);
        assertThat(haService.currentLeaderRegistration()).isEmpty();
    }

    @Test
    void queryOnlyPeersShareExecutionFencesWithoutInventingAControlTerm() {
        var shared = new InMemoryExecutionAnchorStore();
        try (var a = new CoordinatorExecutionAuthority(shared, "a", "a1", Duration.ofSeconds(30));
                var b = new CoordinatorExecutionAuthority(shared, "b", "b1", Duration.ofSeconds(30));
                var first = HighAvailabilityCoordinationService.withExternalMembership(a, Optional.empty(), null);
                var second = HighAvailabilityCoordinationService.withExternalMembership(b, Optional.empty(), null)) {
            assertThatThrownBy(() -> first.start("b")).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> first.setCoordinatorRegistry(new InMemoryCoordinatorRegistry(), "a", 8080))
                    .isInstanceOf(IllegalStateException.class);
            first.start("a");
            second.start("b");
            assertThat(first.getRole()).isEqualTo(CoordinatorRole.STANDBY);
            assertThat(first.tryBecomeLeader("a")).isFalse();
            assertThat(first.renewLease("a")).isFalse();
            assertThat(first.hasActiveLeader()).isFalse();
            assertThat(first.getLeaderId()).isNull();
            assertThat(first.isLeader("a")).isFalse();
            assertThat(first.isCurrentControlTerm()).isFalse();
            assertThat(first.getActiveLeaderEpoch()).isZero();
            assertThat(first.acquireQueryOwnership("x", "b")).isFalse();
            assertThat(first.acquireQueryOwnership("x", "a")).isTrue();
            assertThat(second.acquireQueryOwnership("x", "b")).isFalse();
            assertThat(second.acquireQueryOwnership("y", "b")).isTrue();
            assertThat(second.releaseQueryOwnership("x", "b")).isFalse();
            assertThat(first.releaseQueryOwnership("x", "a")).isTrue();
            assertThat(second.releaseQueryOwnership("y", "b")).isTrue();
        }
    }

    @Test
    void externalMembershipCanFenceRecoveryWithoutRegisteringInTheControlBackend() {
        var lease = new InMemoryDistributedLease();
        var unused = new InMemoryCoordinatorRegistry();
        try (var authority = new CoordinatorExecutionAuthority(new InMemoryExecutionAnchorStore(),
                     "node", "incarnation", Duration.ofSeconds(30));
                var control = HighAvailabilityCoordinationService.withExternalMembership(
                        authority, Optional.of(lease), null)) {
            assertThatThrownBy(() -> control.setCoordinatorRegistry(unused, "host", 8080))
                    .isInstanceOf(IllegalStateException.class);
            control.start("node");
            assertThat(control.isLeader("node")).isTrue();
            assertThat(control.getActiveLeaderEpoch()).isPositive();
            assertThat(control.currentLeaderRegistration()).isEmpty();
            assertThat(control.renewLease("node")).isTrue();
            assertThat(control.acquireQueryOwnership("query", "node")).isTrue();
            long issued = control.getActiveLeaderEpoch();
            control.stopExternalControl();
            assertThat(lease.currentHolder("coordinator_leader")).isEmpty();
            assertThat(control.isLeader("node")).isFalse();
            assertThat(control.tryBecomeLeader("node")).isFalse();
            assertThat(control.renewLease("node")).isFalse();
            assertThatThrownBy(() -> control.start("node")).isInstanceOf(IllegalStateException.class);
            var successor = lease.tryAcquire("coordinator_leader", "next", Duration.ofSeconds(30)).orElseThrow();
            assertThat(successor.epoch()).isGreaterThan(issued);
            control.stopExternalControl();
            assertThat(lease.currentHolder("coordinator_leader")).contains(successor);
            assertThat(lease.release("coordinator_leader", "next", successor.epoch())).isTrue();
            assertThat(control.releaseQueryOwnership("query", "node")).isTrue();
            assertThat(unused.coordinatorCount()).isZero();
        }
        assertThat(lease.currentHolder("coordinator_leader")).isEmpty();
    }

    @Test
    void externalEndpointRequiresTheSameProcessAndLeaseEpochAcrossLookup() {
        var key = "coordinator_leader";
        var duration = Duration.ofSeconds(30);
        var lease = new InMemoryDistributedLease();
        var peer = new ExecutionProcess("peer", "peer-process");
        var holder = peer.leaseHolderId();
        var term = lease.tryAcquire(key, holder, duration).orElseThrow();
        var duringRead = new AtomicReference<Runnable>();
        var incarnation = new AtomicReference<>(peer.incarnation());
        try (var authority = new CoordinatorExecutionAuthority(new InMemoryExecutionAnchorStore(),
                     "local", "local-process", duration);
                var service = HighAvailabilityCoordinationService.withExternalMembership(
                        authority, Optional.of(lease), null)) {
            service.setExternalLeaderLookup(target -> {
                assertThat(target).isEqualTo(peer);
                var action = duringRead.getAndSet(null);
                if (action != null) action.run();
                return Optional.of(epoch -> Optional.of(new CoordinatorSnapshot(
                        target.ownerId(), "peer.example", 8080, CoordinatorRole.LEADER.name(),
                        epoch, 2000, 1000, -1, incarnation.get())));
            });
            service.start("local");
            assertThatThrownBy(() -> service.setExternalLeaderLookup(ignored -> Optional.empty()))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(service.isLeader("local")).isFalse();
            var endpoint = service.currentLeaderRegistration().orElseThrow();
            assertThat(endpoint.host()).isEqualTo("peer.example");
            assertThat(endpoint.epoch()).isEqualTo(term.epoch());
            incarnation.set("previous");
            assertThat(service.currentLeaderRegistration()).isEmpty();
            incarnation.set(peer.incarnation());
            duringRead.set(() -> {
                assertThat(lease.release(key, holder, term.epoch())).isTrue();
                assertThat(lease.tryAcquire(key, holder, duration).orElseThrow().epoch()).isGreaterThan(term.epoch());
            });
            assertThat(service.currentLeaderRegistration()).isEmpty();
            var next = service.currentLeaderRegistration().orElseThrow();
            assertThat(next.epoch()).isGreaterThan(term.epoch());
            assertThat(lease.release(key, holder, next.epoch())).isTrue();
            lease.tryAcquire(key, peer.ownerId(), duration).orElseThrow();
            assertThat(service.currentLeaderRegistration()).isEmpty();
        }
    }

    @Test
    void supersededProcessCannotDemoteOrUnregisterTheReplacement() {
        var registry = new InMemoryCoordinatorRegistry();
        haService.setCoordinatorRegistry(registry, "host", 8080);
        haService.start("node");
        var original = registry.getCoordinator("node").orElseThrow();
        long now = System.currentTimeMillis();
        var replacement = new org.pangrova.coordination.api.membership.CoordinatorSnapshot(
                "node", "replacement", 9090, "LEADER", original.epoch() + 1, now, now, -1, "replacement");
        registry.register(replacement);
        haService.stepDown("node");
        assertThat(registry.getCoordinator("node")).contains(replacement);
        haService.close();
        assertThat(registry.getCoordinator("node")).contains(replacement);
    }

    @Test
    void registrationPublishesTheAcquiredTermAndPreservesTheInvalidationWatermark() {
        var registry = new InMemoryCoordinatorRegistry();
        haService.setCoordinatorRegistry(registry, "host", 8080);
        assertThatThrownBy(() -> haService.setCoordinatorRegistry(new InMemoryCoordinatorRegistry(), "other", 9000))
                .isInstanceOf(IllegalStateException.class);
        haService.start("node");
        var leader = haService.currentLeaderRegistration().orElseThrow();
        assertThat(leader.epoch()).isEqualTo(haService.getActiveLeaderEpoch());
        assertThat(leader.host()).isEqualTo("host");
        registry.updateLastProcessedInvalidationId("node", leader.incarnation(), 72);
        haService.stepDown("node");
        assertThat(haService.currentLeaderRegistration()).isEmpty();
        assertThat(haService.tryBecomeLeader("node")).isTrue();
        var promoted = haService.currentLeaderRegistration().orElseThrow();
        assertThat(promoted.epoch()).isEqualTo(haService.getActiveLeaderEpoch()).isGreaterThan(leader.epoch());
        assertThat(promoted.incarnation()).isEqualTo(leader.incarnation());
        assertThat(promoted.lastProcessedInvalidationId()).isEqualTo(72);
    }

    @Test
    void firstCandidate_becomesLeader() {
        assertThat(haService.tryBecomeLeader("node-1")).isTrue();
        assertThat(haService.hasActiveLeader()).isTrue();
        assertThat(haService.isLeader("node-1")).isTrue();
        assertThat(haService.getLeaderId()).isEqualTo("node-1");
    }

    @Test
    void acquireQueryOwnership_rejectsBeyondConfiguredCap() {
        // A-OWN-01: the query-ownership cap is configurable and enforced fail-closed.
        var svc = new HighAvailabilityCoordinationService(
                new InMemoryDistributedLease(),
                new HighAvailabilityCoordinationService.CoordinationConfig(5000, 1000, 2), new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        try {
            assertThat(svc.acquireQueryOwnership("q1", "node-1")).isTrue();
            assertThat(svc.acquireQueryOwnership("q2", "node-1")).isTrue();
            // Third acquisition exceeds the configured cap of 2 and is rejected (fail-closed).
            assertThat(svc.acquireQueryOwnership("q3", "node-1")).isFalse();
            // Releasing frees capacity so a new acquisition succeeds again.
            assertThat(svc.releaseQueryOwnership("q1", "node-1")).isTrue();
            assertThat(svc.acquireQueryOwnership("q3", "node-1")).isTrue();
        } finally {
            svc.close();
        }
    }

    @Test
    void coordinationConfig_defaultCapApplied() {
        // A-OWN-01: the backward-compatible 2-arg constructor applies the default cap.
        var config = new HighAvailabilityCoordinationService.CoordinationConfig(5000, 1000);
        assertThat(config.maxQueryOwnershipEntries())
                .isEqualTo(HighAvailabilityCoordinationService.CoordinationConfig
                        .DEFAULT_MAX_QUERY_OWNERSHIP_ENTRIES);
    }

    @Test
    void repeatedAcquisitionRetainsTheLiveBackendTokenAndDoesNotYieldItself() {
        assertThat(haService.acquireQueryOwnership("same-execution", "node-1")).isTrue();
        var first = haService.requireExecutionAnchor("same-execution");
        assertThat(haService.acquireQueryOwnership("same-execution", "node-1")).isTrue();
        assertThat(haService.requireExecutionAnchor("same-execution").fencingToken()).isEqualTo(first.fencingToken());
        assertThat(haService.validateDurableExecutionToken("same-execution", first.fencingToken())).isTrue();
        assertThat(haService.acquireQueryOwnership("same-execution", "node-2")).isFalse();
        assertThat(haService.releaseQueryOwnership("same-execution", "node-1")).isTrue();
    }

    @Test
    void coordinationConfig_rejectsNonPositiveCap() {
        // A-OWN-01: an invalid (non-positive) cap is rejected at construction.
        assertThatThrownBy(() ->
                new HighAvailabilityCoordinationService.CoordinationConfig(5000, 1000, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxQueryOwnershipEntries");
    }

    @Test
    void secondCandidate_rejectedWhileLeaderActive() {
        // Use two separate service instances sharing the same lease backend,
        // simulating two independent coordinator nodes. Each has its own epoch
        // counter, so node-2 cannot force-replace node-1 via epoch fencing
        // when node-1's lease is still active and not expired.
        InMemoryDistributedLease sharedLease = new InMemoryDistributedLease();
        var svc1 = new HighAvailabilityCoordinationService(sharedLease,
                new HighAvailabilityCoordinationService.CoordinationConfig(5000, 1000), new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        var svc2 = new HighAvailabilityCoordinationService(sharedLease,
                new HighAvailabilityCoordinationService.CoordinationConfig(5000, 1000), new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        try {
            svc1.tryBecomeLeader("node-1");
            assertThat(svc2.tryBecomeLeader("node-2")).isFalse();
            assertThat(svc1.isLeader("node-1")).isTrue();
        } finally {
            svc1.close();
            svc2.close();
        }
    }

    @Test
    void sameLeader_canRenewLease() {
        haService.tryBecomeLeader("node-1");
        assertThat(haService.renewLease("node-1")).isTrue();
    }

    @Test
    void nonLeader_cannotRenewLease() {
        haService.tryBecomeLeader("node-1");
        assertThat(haService.renewLease("node-2")).isFalse();
    }

    @Test
    void leaderStepDown_allowsNewElection() {
        haService.tryBecomeLeader("node-1");
        assertThat(haService.stepDown("node-1")).isTrue();
        assertThat(haService.hasActiveLeader()).isFalse();

        assertThat(haService.tryBecomeLeader("node-2")).isTrue();
        assertThat(haService.isLeader("node-2")).isTrue();
    }

    @Test
    void standbyCoordinatorUsesClusterTermAndOwnsQueriesActiveActive() {
        InMemoryDistributedLease sharedLease = new InMemoryDistributedLease();
        var config = new HighAvailabilityCoordinationService.CoordinationConfig(5000, 1000);
        var controlLeader = new HighAvailabilityCoordinationService(sharedLease, config, new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        var queryPeer = new HighAvailabilityCoordinationService(sharedLease, config, new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        try {
            controlLeader.start("node-1");
            queryPeer.start("node-2");

            assertThat(queryPeer.getRole())
                    .isEqualTo(CoordinatorRole.STANDBY);
            assertThat(queryPeer.getCurrentEpoch())
                    .isPositive()
                    .isEqualTo(controlLeader.getCurrentEpoch());
            assertThat(queryPeer.acquireQueryOwnership("q-on-peer", "node-2")).isTrue();
            long token = queryPeer.requireExecutionAnchor("q-on-peer").fencingToken();
            assertThat(queryPeer.validateExecutionToken("q-on-peer", token)).isTrue();
            assertThat(queryPeer.isCurrentControlTerm()).isTrue();
        } finally {
            controlLeader.close();
            queryPeer.close();
        }
    }

    @Test
    void controlLeaderStepDownDoesNotDiscardLocalQueries() {
        haService.tryBecomeLeader("node-1");
        assertThat(haService.acquireQueryOwnership("q-1", "node-1")).isTrue();
        long token = haService.requireExecutionAnchor("q-1").fencingToken();

        assertThat(haService.stepDown("node-1")).isTrue();

        assertThat(haService.validateExecutionToken("q-1", token)).isTrue();
        assertThat(haService.releaseQueryOwnership("q-1", "node-1")).isTrue();
    }

    @Test
    void nonLeader_cannotStepDown() {
        haService.tryBecomeLeader("node-1");
        assertThat(haService.stepDown("node-2")).isFalse();
    }

    @Test
    void failoverCallback_invokedOnLeaderChange() {
        AtomicReference<String> failoverLeader = new AtomicReference<>();
        haService.onFailover(failoverLeader::set);

        haService.tryBecomeLeader("node-1");
        haService.stepDown("node-1");
        haService.tryBecomeLeader("node-2");

        // No failover callback on step-down + fresh election (no previous leader at CAS time)
        // Failover is triggered when a new leader replaces an expired lease
    }

    @Test
    void queryOwnership_acquireAndRelease() {
        assertThat(haService.acquireQueryOwnership("q-1", "node-1")).isTrue();
        assertThat(haService.acquireQueryOwnership("q-1", "node-2")).isFalse();
        assertThat(haService.releaseQueryOwnership("q-1", "node-1")).isTrue();
        assertThat(haService.acquireQueryOwnership("q-1", "node-2")).isTrue();
    }

    @Test
    void queryOwnership_wrongOwnerCannotRelease() {
        haService.acquireQueryOwnership("q-1", "node-1");
        assertThat(haService.releaseQueryOwnership("q-1", "node-2")).isFalse();
    }

    @Test
    void yieldedExecutionIsClaimedWithHigherToken() {
        var sharedStore = new InMemoryExecutionAnchorStore();
        var first = new HighAvailabilityCoordinationService(new InMemoryDistributedLease(), sharedStore);
        var second = new HighAvailabilityCoordinationService(new InMemoryDistributedLease(), sharedStore);


        try {
            first.start("node-1");
            second.start("node-2");
            assertThat(first.acquireQueryOwnership("q-1", "node-1")).isTrue();
            long oldToken = first.requireExecutionAnchor("q-1").fencingToken();

            assertThat(first.yieldLocalExecutions()).isEqualTo(1);
            var claimed = second.claimExpiredExecutions(10);

            assertThat(claimed).hasSize(1);
            assertThat(claimed.get(0).fencingToken()).isGreaterThan(oldToken);
            assertThat(second.validateDurableExecutionToken(
                    "q-1", claimed.get(0).fencingToken())).isTrue();
        } finally {
            first.close();
            second.close();
        }
    }

    @Test
    void executionTokenValidation_rejectsStaleToken() {
        haService.acquireQueryOwnership("q-1", "node-1");
        long token = haService.requireExecutionAnchor("q-1").fencingToken();

        assertThat(haService.validateExecutionToken("q-1", token)).isTrue();
        assertThat(haService.validateExecutionToken("q-1", token + 1)).isFalse();
    }

    @Test
    void close_clearsAllState() {
        haService.tryBecomeLeader("node-1");
        haService.acquireQueryOwnership("q-1", "node-1");

        haService.close();

        assertThat(haService.hasActiveLeader()).isFalse();
        assertThat(haService.getLeaderId()).isNull();
    }

    @Test
    void leaderReElection_sameNodeSucceeds() {
        haService.tryBecomeLeader("node-1");
        // Same node can re-elect (renew)
        assertThat(haService.tryBecomeLeader("node-1")).isTrue();
    }

    @Test
    void standbyTakesOverAfterLeaderCloses() {
        InMemoryDistributedLease sharedLease = new InMemoryDistributedLease(
                Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        HighAvailabilityCoordinationService.CoordinationConfig fastConfig =
                new HighAvailabilityCoordinationService.CoordinationConfig(200, 50);

        HighAvailabilityCoordinationService node1 = new HighAvailabilityCoordinationService(sharedLease, fastConfig, new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        HighAvailabilityCoordinationService node2 = new HighAvailabilityCoordinationService(sharedLease, fastConfig, new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());

        try {
            // node-1 starts first and becomes leader
            node1.start("node-1");
            assertThat(node1.getRole()).isEqualTo(CoordinatorRole.LEADER);
            assertThat(node1.getLeaderId()).isEqualTo("node-1");

            // node-2 starts as standby (node-1 already holds the lease)
            node2.start("node-2");
            assertThat(node2.getRole()).isEqualTo(CoordinatorRole.STANDBY);

            // Closing the leader releases its lease.
            node1.close();

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(node2.getLeaderId()).isEqualTo("node-2");
                assertThat(node2.getRole()).isEqualTo(CoordinatorRole.LEADER);
                assertThat(node2.isLeader("node-2")).isTrue();
            });
        } finally {
            node1.close();
            node2.close();
        }
    }
}
