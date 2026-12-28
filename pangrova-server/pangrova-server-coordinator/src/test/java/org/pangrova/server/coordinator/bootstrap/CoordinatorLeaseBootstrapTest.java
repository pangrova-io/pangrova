package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.persistence.coordination.api.provider.CoordinationProvider;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests exact backend selection and a real relational lease, without changing process configuration. */
@ResourceLock("SYSTEM_PROPERTIES")
class CoordinatorLeaseBootstrapTest {
    private static final String BACKEND = "pangrova.coordination.lease.backend";
    private static final String CONNECT = "pangrova.coordination.lease.zookeeper.connectString";
    private final Map<String, String> previous = new HashMap<>();

    @BeforeEach
    void rememberProperties() {
        previous.put(BACKEND, System.getProperty(BACKEND));
        previous.put(CONNECT, System.getProperty(CONNECT));
    }

    @AfterEach
    void restoreProperties() {
        previous.forEach((key, value) -> {
            if (value == null) System.clearProperty(key);
            else System.setProperty(key, value);
        });
    }

    @Test
    void quorumLeaseAndMembershipUseTheAssembledCoordinatorClasspath() throws Exception {
        try (var quorum = new GenericContainer<>(DockerImageName.parse("zookeeper:3.8.4"))
                .withExposedPorts(2181)) {
            quorum.start();
            System.setProperty(BACKEND, "zookeeper");
            System.setProperty(CONNECT, quorum.getHost() + ":" + quorum.getMappedPort(2181));
            try (var first = CoordinatorLeaseBootstrap.resolve(null);
                    var second = CoordinatorLeaseBootstrap.resolve(null);
                    var mixed = CoordinatorLeaseBootstrap.forMetadata(null, CoordinatorDeploymentRole.COMBINED,
                            true, false).orElseThrow()) {
                assertThat(mixed).isNotInstanceOf(CoordinationProvider.WithRegistry.class);
                String key = "coordinator_leader";
                var ttl = Duration.ofSeconds(30);
                var original = first.lease().tryAcquire(key, "one", ttl).orElseThrow();
                assertThat(second.lease().tryAcquire(key, "two", ttl)).isEmpty();
                long now = System.currentTimeMillis();
                first.registry().register(new org.pangrova.coordination.api.membership.CoordinatorSnapshot(
                        "one", "host", 8080, "LEADER", original.epoch(), now, now, -1, "process"));
                assertThat(first.registry().heartbeat("one", "process")).isTrue();
                assertThat(second.registry().liveLeaderRegistration("one", original.epoch())).isPresent();
                assertThat(first.lease().release(key, "one", original.epoch())).isTrue();
                var next = second.lease().tryAcquire(key, "two", ttl).orElseThrow();
                assertThat(next.epoch()).isGreaterThan(original.epoch());
                assertThat(first.lease().release(key, "one", original.epoch())).isFalse();
                assertThat(first.registry().unregister("one", "process")).isTrue();
                assertThat(second.lease().release(key, "two", next.epoch())).isTrue();
            }
        }
    }

    @Test
    void metaMaintenanceWithoutTableSchedulingDoesNotOpenAnotherAuthority() {
        System.clearProperty(BACKEND);
        assertThat(CoordinatorLeaseBootstrap.forMetadata(null, CoordinatorDeploymentRole.MAINTENANCE,
                true, false)).isEmpty();
        for (String backend : new String[] {"jdbc", "zk", "unknown"}) {
            System.setProperty(BACKEND, backend);
            assertThatThrownBy(() -> CoordinatorLeaseBootstrap.forMetadata(null,
                    CoordinatorDeploymentRole.MAINTENANCE, true, false))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("cannot select");
        }
    }

    @Test
    void allOtherMetadataRolesStillRequireTheirConfiguredProvider() {
        System.setProperty(BACKEND, "unknown");
        for (var role : CoordinatorDeploymentRole.values()) {
            assertThatThrownBy(() -> CoordinatorLeaseBootstrap.forMetadata(null, role, false, false))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Unknown coordination");
            assertThatThrownBy(() -> CoordinatorLeaseBootstrap.forMetadata(null, role, true, true))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Unknown coordination");
            if (role.isQuery()) {
                assertThatThrownBy(() -> CoordinatorLeaseBootstrap.forMetadata(null, role, true, false))
                        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Unknown coordination");
            }
        }
    }

    @Test
    void unknownBackendFailsInsteadOfSelectingJdbc() {
        System.setProperty(BACKEND, "mistyped-quorum");
        assertThatThrownBy(() -> CoordinatorLeaseBootstrap.resolve(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unknown coordination lease backend");
    }

    @Test
    void quorumRequiresAnExplicitNonblankEndpoint() {
        for (String backend : new String[] {"zookeeper", "zk"}) {
            System.setProperty(BACKEND, backend);
            System.clearProperty(CONNECT);
            assertThatThrownBy(() -> CoordinatorLeaseBootstrap.resolve(null))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("connectString");
            System.setProperty(CONNECT, "   ");
            assertThatThrownBy(() -> CoordinatorLeaseBootstrap.resolve(null))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("connectString");
        }
    }

    @Test
    void rejectsConflictingNamesBeforeOpeningEitherBackend() {
        var factory = java.util.ServiceLoader.load(
                org.pangrova.persistence.coordination.api.provider.CoordinationProviderFactory.class)
                .stream().map(java.util.ServiceLoader.Provider::get)
                .filter(f -> f.id().equals("jdbc")).findFirst().orElseThrow();
        assertThatThrownBy(() -> CoordinatorLeaseBootstrap.open(null, "jdbc", java.util.List.of(factory, factory)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("duplicate");
    }

    @Test
    void jdbcRequiresTheActualMetadataDataSource() {
        System.setProperty(BACKEND, "jdbc");
        assertThatThrownBy(() -> CoordinatorLeaseBootstrap.resolve(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("dataSource");
    }

    @Test
    void defaultAndExplicitJdbcShareTheRealRelationalLeaseAndFencing() throws Exception {
        var dataSource = SharedPostgresContainer.migratedDataSource("bootstrap_lease_selection");
        System.clearProperty(BACKEND);
        var first = CoordinatorLeaseBootstrap.forMetadata(dataSource, CoordinatorDeploymentRole.COMBINED,
                false, false).orElseThrow();
        System.setProperty(BACKEND, " JDBC ");
        var second = CoordinatorLeaseBootstrap.forMetadata(dataSource, CoordinatorDeploymentRole.MAINTENANCE,
                true, true).orElseThrow();
        assertThat(first).isInstanceOf(CoordinationProvider.WithRegistry.class);
        var registration = ((CoordinationProvider.WithRegistry) first).registry();
        assertThat(registration).isNotNull();
        assertThat(second).isNotInstanceOf(CoordinationProvider.WithRegistry.class);
        for (var role : CoordinatorDeploymentRole.values()) {
            if (role.isQuery()) {
                try (var mixed = CoordinatorLeaseBootstrap.forMetadata(dataSource, role, true, false).orElseThrow()) {
                    assertThat(mixed).isNotInstanceOf(CoordinationProvider.WithRegistry.class);
                }
            }
        }
        long now = System.currentTimeMillis();
        registration.register(new org.pangrova.coordination.api.membership.CoordinatorSnapshot(
                "one", "host", 8080, "LEADER", 3, now, now, -1, "process"));
        assertThat(registration.liveLeaderRegistration("one", 3)).isPresent();
        assertThat(registration.liveLeaderRegistration("one", 2)).isEmpty();
        assertThat(registration.unregister("one", "previous-process")).isFalse();
        assertThat(registration.unregister("one", "process")).isTrue();
        var acquired = first.lease().tryAcquire("actual-lease", "owner-one", Duration.ofSeconds(30)).orElseThrow();
        assertThat(second.lease().tryAcquire("actual-lease", "owner-two", Duration.ofSeconds(30))).isEmpty();
        assertThat(first.lease().release(acquired.leaseKey(), acquired.holderId(), acquired.epoch())).isTrue();
        var replacement = second.lease().tryAcquire("actual-lease", "owner-two", Duration.ofSeconds(30)).orElseThrow();
        assertThat(replacement.epoch()).isGreaterThan(acquired.epoch());
        assertThat(first.lease().release(acquired.leaseKey(), acquired.holderId(), acquired.epoch())).isFalse();
        assertThat(second.lease().release(replacement.leaseKey(), replacement.holderId(), replacement.epoch())).isTrue();
    }
}
