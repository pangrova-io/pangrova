package org.pangrova.persistence.coordination.memory.membership;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;

import org.pangrova.coordination.api.enums.CoordinatorRole;
import org.pangrova.coordination.api.membership.CoordinatorSnapshot;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link InMemoryCoordinatorRegistry}.
 *
 * <p>Validates: Requirements 3.2</p>
 */
class InMemoryCoordinatorRegistryTest {

    private final InMemoryCoordinatorRegistry registry = new InMemoryCoordinatorRegistry();

    private CoordinatorSnapshot coordinator(String id, String role, long lastHeartbeatMs) {
        return new CoordinatorSnapshot(id, "host-" + id, 8080, role, 1L, lastHeartbeatMs, lastHeartbeatMs - 10_000);
    }

    @Test
    void registrationMutationsAreConditionalOnTheCallerIncarnation() {
        long now = System.currentTimeMillis();
        registry.register(new CoordinatorSnapshot("node", "a", 8080, "LEADER", 7, now, now, -1, "first"));
        assertThat(registry.updateLastProcessedInvalidationId("node", "first", 72)).isTrue();
        var next = new CoordinatorSnapshot("node", "b", 9090, "STANDBY", 8, now - 5000, now, -1, "second");
        registry.register(next);
        assertThat(registry.heartbeat("node", "first")).isFalse();
        assertThat(registry.updateRole("node", "first", CoordinatorRole.LEADER, 9)).isFalse();
        assertThat(registry.updateLastProcessedInvalidationId("node", "first", 73)).isFalse();
        assertThat(registry.unregister("node", "first")).isFalse();
        assertThat(registry.unregister("node", null)).isFalse();
        assertThat(registry.getCoordinator("node")).contains(next.withInvalidationProgress(72));
        assertThat(registry.heartbeat("node", "second")).isTrue();
        assertThat(registry.updateRole("node", "second", CoordinatorRole.LEADER, 10)).isTrue();
        var current = registry.getCoordinator("node").orElseThrow();
        assertThat(current.epoch()).isEqualTo(10);
        assertThat(current.role()).isEqualTo("LEADER");
        assertThat(current.registeredAtMs()).isEqualTo(now);
        assertThat(current.lastHeartbeatMs()).isGreaterThan(next.lastHeartbeatMs());
        assertThat(current.lastProcessedInvalidationId()).isEqualTo(72);
        assertThat(registry.unregister("node", "second")).isTrue();
        assertThat(registry.unregister("node", "second")).isFalse();
    }

    @Test
    void reregisterUpdatesMembershipAndRetainsTheLastReportedWatermark() {
        long now = System.currentTimeMillis();
        registry.register(new CoordinatorSnapshot("self", "old-host", 8080, "STANDBY", 1, now, now));
        registry.updateLastProcessedInvalidationId("self", null, 181);
        registry.register(new CoordinatorSnapshot("self", "new-host", 9090, "STANDBY", 2, now + 1, now + 1));
        var current = registry.getCoordinator("self").orElseThrow();
        assertThat(current.host()).isEqualTo("new-host");
        assertThat(current.lastProcessedInvalidationId()).isEqualTo(181);
    }

    @Test
    void registerAndGet() {
        CoordinatorSnapshot c = coordinator("c1", "STANDBY", System.currentTimeMillis());
        registry.register(c);

        assertThat(registry.getCoordinator("c1")).isPresent().contains(c);
    }

    @Test
    void registerIsIdempotent() {
        long now = System.currentTimeMillis();
        CoordinatorSnapshot first = coordinator("c1", "STANDBY", now - 5000);
        CoordinatorSnapshot second = coordinator("c1", "LEADER", now);

        registry.register(first);
        registry.register(second);

        assertThat(registry.coordinatorCount()).isEqualTo(1);
        assertThat(registry.getCoordinator("c1")).isPresent().contains(second);
    }

    @Test
    void heartbeatUpdatesTimestamp() {
        long now = System.currentTimeMillis();
        CoordinatorSnapshot c = new CoordinatorSnapshot(
                "c1", "host-a", 8080, "STANDBY", 5L, now - 5000, now - 60_000, -1L, "instance-c1");
        registry.register(c);

        registry.heartbeat("c1", "instance-c1");

        CoordinatorSnapshot updated = registry.getCoordinator("c1").orElseThrow();
        // timestamp updated
        assertThat(updated.lastHeartbeatMs()).isGreaterThanOrEqualTo(now);
        // identity fields unchanged
        assertThat(updated.coordinatorId()).isEqualTo("c1");
        assertThat(updated.host()).isEqualTo("host-a");
        assertThat(updated.httpPort()).isEqualTo(8080);
        assertThat(updated.role()).isEqualTo("STANDBY");
        assertThat(updated.epoch()).isEqualTo(5L);
        assertThat(updated.registeredAtMs()).isEqualTo(now - 60_000);
        assertThat(updated.incarnation()).isEqualTo("instance-c1");
    }

    @Test
    void heartbeatForUnregisteredCoordinatorIsNoOp() {
        registry.heartbeat("unknown", null);

        assertThat(registry.getCoordinator("unknown")).isEmpty();
        assertThat(registry.coordinatorCount()).isZero();
    }

    @Test
    void unregisterRemovesCoordinator() {
        registry.register(coordinator("c1", "STANDBY", System.currentTimeMillis()));
        registry.unregister("c1", null);

        assertThat(registry.getCoordinator("c1")).isEmpty();
        assertThat(registry.coordinatorCount()).isZero();
    }

    @Test
    void unregisterUnknownCoordinatorIsNoOp() {
        registry.unregister("ghost", null);

        assertThat(registry.coordinatorCount()).isZero();
    }

    @Test
    void updateRoleChangesRole() {
        long now = System.currentTimeMillis();
        registry.register(coordinator("c1", "STANDBY", now));

        registry.updateRole("c1", null, CoordinatorRole.LEADER, 1L);

        CoordinatorSnapshot updated = registry.getCoordinator("c1").orElseThrow();
        assertThat(updated.role()).isEqualTo("LEADER");
    }

    @Test
    void updateRoleForUnregisteredIsNoOp() {
        registry.updateRole("ghost", null, CoordinatorRole.LEADER, 1L);

        assertThat(registry.coordinatorCount()).isZero();
    }

    @Test
    void getLeaderReturnsLeader() {
        long now = System.currentTimeMillis();
        registry.register(coordinator("c1", "LEADER", now));
        registry.register(coordinator("c2", "STANDBY", now));

        assertThat(registry.liveLeaderRegistration("c1", 1L)).isPresent();
        assertThat(registry.liveLeaderRegistration("c1", 1L).get().coordinatorId()).isEqualTo("c1");
    }

    @Test
    void getLeaderReturnsEmptyWhenNoLeader() {
        long now = System.currentTimeMillis();
        registry.register(coordinator("c1", "STANDBY", now));
        registry.register(coordinator("c2", "STANDBY", now));

        assertThat(registry.liveLeaderRegistration("c1", 1L)).isEmpty();
    }

    @Test
    void getAllCoordinatorsFiltersStale() {
        long now = System.currentTimeMillis();
        CoordinatorSnapshot fresh = coordinator("fresh", "STANDBY", now);
        CoordinatorSnapshot stale = coordinator("stale", "STANDBY", now - 60_000);

        registry.register(fresh);
        registry.register(stale);

        List<CoordinatorSnapshot> active = registry.getAllCoordinators(Duration.ofSeconds(30));
        assertThat(active).hasSize(1);
        assertThat(active.get(0).coordinatorId()).isEqualTo("fresh");
    }

    @Test
    void expireStaleRemovesOldEntries() {
        long now = System.currentTimeMillis();
        registry.register(coordinator("old1", "STANDBY", now - 120_000));
        registry.register(coordinator("old2", "STANDBY", now - 90_000));
        registry.register(coordinator("fresh", "LEADER", now));

        int expired = registry.expireStale(Duration.ofSeconds(60));

        assertThat(expired).isEqualTo(2);
        assertThat(registry.coordinatorCount()).isEqualTo(1);
        assertThat(registry.getCoordinator("fresh")).isPresent();
        assertThat(registry.getCoordinator("old1")).isEmpty();
        assertThat(registry.getCoordinator("old2")).isEmpty();
    }

    @Test
    void expireStaleReturnsZeroWhenNoneStale() {
        long now = System.currentTimeMillis();
        registry.register(coordinator("c1", "LEADER", now));
        registry.register(coordinator("c2", "STANDBY", now));

        int expired = registry.expireStale(Duration.ofSeconds(60));

        assertThat(expired).isZero();
        assertThat(registry.coordinatorCount()).isEqualTo(2);
    }
}
