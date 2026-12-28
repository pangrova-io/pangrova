package org.pangrova.persistence.coordination.postgresql.membership;


import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Optional;

import javax.sql.DataSource;

import org.pangrova.coordination.api.membership.CoordinatorSnapshot;
import org.pangrova.coordination.api.enums.CoordinatorRole;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration test for {@link JdbcCoordinatorRegistry} using TestContainers PostgreSQL.
 * Validates register, updateRole, liveLeaderRegistration, heartbeat, expireStale, and unregister.
 *
 * <p>Validates: Requirements 4.2</p>
 */
class JdbcCoordinatorRegistryIntegrationTest extends ContainerTestBase {

    private DataSource dataSource;
    private JdbcCoordinatorRegistry registry;

    @BeforeEach
    void setUp() throws Exception {
        dataSource = org.pangrova.testing.testkit.postgres.MigratedPostgres.create();
        registry = new JdbcCoordinatorRegistry(dataSource);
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
    void registerAndGetCoordinator() {
        long now = System.currentTimeMillis();
        CoordinatorSnapshot coordinator = newCoordinator("c-1", "STANDBY", now);
        registry.register(coordinator);

        Optional<CoordinatorSnapshot> result = registry.getCoordinator("c-1");
        assertThat(result).isPresent();
        CoordinatorSnapshot got = result.get();
        assertThat(got.coordinatorId()).isEqualTo("c-1");
        assertThat(got.host()).isEqualTo("host-1");
        assertThat(got.httpPort()).isEqualTo(8080);
        assertThat(got.role()).isEqualTo("STANDBY");
        assertThat(got.epoch()).isEqualTo(1L);
        assertThat(got.lastHeartbeatMs()).isEqualTo(now);
        assertThat(got.registeredAtMs()).isEqualTo(now);
    }

    @Test
    void registerIsIdempotentUpsert() throws Exception {
        long now = System.currentTimeMillis();
        CoordinatorSnapshot first = new CoordinatorSnapshot(
                "c-dup", "host-old", 8080, "STANDBY", 1L, now, now);
        registry.register(first);

        CoordinatorSnapshot second = new CoordinatorSnapshot(
                "c-dup", "host-new", 9999, "LEADER", 2L, now + 1000, now + 1000);
        registry.register(second);

        // Verify only one row exists
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(
                     "SELECT COUNT(*) FROM coordinator_registry WHERE coordinator_id='c-dup'")) {
            rs.next();
            assertThat(rs.getInt(1)).isEqualTo(1);
        }

        // Verify second registration overwrote the first
        Optional<CoordinatorSnapshot> result = registry.getCoordinator("c-dup");
        assertThat(result).isPresent();
        CoordinatorSnapshot got = result.get();
        assertThat(got.host()).isEqualTo("host-new");
        assertThat(got.httpPort()).isEqualTo(9999);
        assertThat(got.role()).isEqualTo("LEADER");
        assertThat(got.epoch()).isEqualTo(2L);
    }

    @Test
    void heartbeatUpdatesTimestamp() {
        long now = System.currentTimeMillis();
        CoordinatorSnapshot coordinator = newCoordinator("c-hb", "STANDBY", now);
        registry.register(coordinator);

        registry.heartbeat("c-hb", null);

        CoordinatorSnapshot got = registry.getCoordinator("c-hb").orElseThrow();
        assertThat(got.lastHeartbeatMs()).isGreaterThanOrEqualTo(now);
        // Static fields unchanged
        assertThat(got.coordinatorId()).isEqualTo("c-hb");
        assertThat(got.host()).isEqualTo("host-1");
        assertThat(got.httpPort()).isEqualTo(8080);
        assertThat(got.role()).isEqualTo("STANDBY");
        assertThat(got.epoch()).isEqualTo(1L);
    }

    @Test
    void updateRoleChangesRole() {
        long now = System.currentTimeMillis();
        CoordinatorSnapshot coordinator = newCoordinator("c-role", "STANDBY", now);
        registry.register(coordinator);

        registry.updateRole("c-role", null, CoordinatorRole.LEADER, 1L);

        CoordinatorSnapshot got = registry.getCoordinator("c-role").orElseThrow();
        assertThat(got.role()).isEqualTo("LEADER");
        // Other fields unchanged
        assertThat(got.coordinatorId()).isEqualTo("c-role");
        assertThat(got.host()).isEqualTo("host-1");
        assertThat(got.httpPort()).isEqualTo(8080);
        assertThat(got.epoch()).isEqualTo(1L);
    }

    @Test
    void getLeaderReturnsActiveLeader() {
        long now = System.currentTimeMillis();
        CoordinatorSnapshot leader = new CoordinatorSnapshot(
                "c-leader", "host-leader", 8080, "LEADER", 1L, now, now);
        registry.register(new CoordinatorSnapshot("other", "stale", 9000, "LEADER", 1L, now, now));
        registry.register(leader);
        assertThat(registry.liveLeaderRegistration("c-leader", 2L)).isEmpty();
        assertThat(registry.liveLeaderRegistration("missing", 1L)).isEmpty();

        Optional<CoordinatorSnapshot> result = registry.liveLeaderRegistration("c-leader", 1L);
        assertThat(result).isPresent();
        assertThat(result.get().coordinatorId()).isEqualTo("c-leader");
        assertThat(result.get().role()).isEqualTo("LEADER");
    }

    @Test
    void getLeaderReturnsEmptyWhenNoLeader() {
        long now = System.currentTimeMillis();
        CoordinatorSnapshot standby1 = new CoordinatorSnapshot(
                "c-s1", "host-1", 8080, "STANDBY", 1L, now, now);
        CoordinatorSnapshot standby2 = new CoordinatorSnapshot(
                "c-s2", "host-2", 8081, "STANDBY", 1L, now, now);
        registry.register(standby1);
        registry.register(standby2);

        Optional<CoordinatorSnapshot> result = registry.liveLeaderRegistration("c-s1", 1L);
        assertThat(result).isEmpty();
    }

    @Test
    void getLeaderReturnsEmptyWhenLeaderStale() {
        long now = System.currentTimeMillis();
        // Leader with heartbeat older than 30s (the default stale threshold)
        CoordinatorSnapshot staleLeader = new CoordinatorSnapshot(
                "c-stale-leader", "host-1", 8080, "LEADER", 1L,
                now - Duration.ofSeconds(60).toMillis(), now - Duration.ofSeconds(60).toMillis());
        registry.register(staleLeader);

        Optional<CoordinatorSnapshot> result = registry.liveLeaderRegistration("c-stale-leader", 1L);
        assertThat(result).isEmpty();
    }

    @Test
    void getAllCoordinatorsFiltersStale() {
        long now = System.currentTimeMillis();
        // Fresh coordinator
        CoordinatorSnapshot fresh = new CoordinatorSnapshot(
                "c-fresh", "host-1", 8080, "STANDBY", 1L, now, now);
        registry.register(fresh);

        // Stale coordinator: heartbeat 10 minutes ago
        CoordinatorSnapshot stale = new CoordinatorSnapshot(
                "c-stale", "host-2", 8081, "STANDBY", 1L,
                now - Duration.ofMinutes(10).toMillis(), now - Duration.ofMinutes(10).toMillis());
        registry.register(stale);

        List<CoordinatorSnapshot> active = registry.getAllCoordinators(Duration.ofMinutes(5));
        assertThat(active).hasSize(1);
        assertThat(active.get(0).coordinatorId()).isEqualTo("c-fresh");
    }

    @Test
    void expireStaleRemovesOldEntries() {
        long now = System.currentTimeMillis();
        // Old coordinator
        CoordinatorSnapshot old = new CoordinatorSnapshot(
                "c-old", "host-1", 8080, "STANDBY", 1L,
                now - Duration.ofHours(1).toMillis(), now - Duration.ofHours(1).toMillis());
        registry.register(old);

        // Recent coordinator
        CoordinatorSnapshot recent = new CoordinatorSnapshot(
                "c-recent", "host-2", 8081, "LEADER", 1L, now, now);
        registry.register(recent);

        int expired = registry.expireStale(Duration.ofMinutes(30));
        assertThat(expired).isEqualTo(1);
        assertThat(registry.getCoordinator("c-old")).isEmpty();
        assertThat(registry.getCoordinator("c-recent")).isPresent();
    }

    @Test
    void unregisterRemovesCoordinator() {
        long now = System.currentTimeMillis();
        registry.register(newCoordinator("c-rm", "STANDBY", now));
        assertThat(registry.getCoordinator("c-rm")).isPresent();

        registry.unregister("c-rm", null);
        assertThat(registry.getCoordinator("c-rm")).isEmpty();
    }

    // --- helpers ---

    private static CoordinatorSnapshot newCoordinator(String id, String role, long lastHeartbeatMs) {
        return new CoordinatorSnapshot(id, "host-1", 8080, role, 1L, lastHeartbeatMs, lastHeartbeatMs);
    }




}
