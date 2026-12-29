package org.pangrova.server.coordinator.bootstrap;

// IllegalStateException is used for the fail-fast check
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

@org.junit.jupiter.api.parallel.ResourceLock("SYSTEM_PROPERTIES")
@DisplayName("Coordinator requires MetaServer on every network")
class HaLeaseBackendFallbackTest {

    @Test
    void explicitBackendCannotBecomeALoopbackMemoryLease() {
        String key = "pangrova.coordination.lease.backend";
        String previous = System.getProperty(key);
        try {
            var config = new CoordinatorBootstrapConfig(
                    new CoordinatorBootstrapConfig.CoreConfig("coord", 0,
                            CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS,
                            org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole.COMBINED, "127.0.0.1"),
                    new CoordinatorBootstrapConfig.FeatureFlags(false, false, false, false, false, false,
                            false, false, false, false, false),
                    CoordinatorBootstrapConfig.QueryConfig.defaults(),
                    new CoordinatorBootstrapConfig.TransportConfig(0, 1024L, "localhost", null),
                    CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), null, null, null);
            for (String backend : java.util.List.of("jdbc", "zk", "misspelt")) {
                System.setProperty(key, backend);
                assertThatThrownBy(() -> new CoordinatorBootstrap(config).start())
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("cannot select a control lease backend");
            }
        } finally {
            if (previous == null) System.clearProperty(key);
            else System.setProperty(key, previous);
        }
    }

    @Test
    @DisplayName("Multi-node deployment with non-loopback host fails fast when no datasource")
    void multiNodeNonLoopbackHostFailsFast() {
        // Configure with a non-loopback advertised host but no metadata JDBC (no datasource)
        CoordinatorBootstrapConfig config = new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig(
                        "coord-1", 0, CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS, org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole.COMBINED, "0.0.0.0"),
                new CoordinatorBootstrapConfig.FeatureFlags(
                        false, false, false, false, false, false, false, false,
                        false, false, false),
                CoordinatorBootstrapConfig.QueryConfig.defaults(),
                new CoordinatorBootstrapConfig.TransportConfig(0, 256L * 1024 * 1024,
                        "10.0.0.5", null),  // non-loopback → multi-node
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(),
                null, null, null);  // no metadata JDBC config → no datasource

        CoordinatorBootstrap bootstrap = new CoordinatorBootstrap(config);

        // Starting must fail fast before accepting a process-local lease in a multi-node deployment.
        assertThatThrownBy(bootstrap::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("requires MetaServer");
    }

    @Test
    @DisplayName("Multi-node deployment with non-loopback advertised host and different coordinator ID fails fast")
    void multiNodeNonLoopbackAlternativeHostFailsFast() {
        CoordinatorBootstrapConfig config = new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig(
                        "coord-2", 0, CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS, org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole.COMBINED, "0.0.0.0"),
                new CoordinatorBootstrapConfig.FeatureFlags(
                        false, false, false, false, false, false, false, false,
                        false, false, false),
                CoordinatorBootstrapConfig.QueryConfig.defaults(),
                new CoordinatorBootstrapConfig.TransportConfig(0, 256L * 1024 * 1024,
                        "192.168.1.100", null),  // non-loopback → multi-node
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(),
                null, null, null);  // no metadata JDBC config → no datasource

        CoordinatorBootstrap bootstrap = new CoordinatorBootstrap(config);

        assertThatThrownBy(bootstrap::start)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("requires MetaServer");
    }

    @Test
    void loopbackStillRequiresMetaMembership() {
        var config = CoordinatorBootstrapConfig.withDefaults("coord-3", 0);
        assertThatThrownBy(() -> new CoordinatorBootstrap(config).start())
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("requires MetaServer");
    }
}
