package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.testinfra.ModelAuthorityFixtures;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoordinatorCompactionDeploymentTest {
    @Test
    void qualifiedDeploymentRequiresQueryOwnerBeforeStartup() {
        var config = new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig("coordinator", 0,
                        CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS,
                        CoordinatorDeploymentRole.MAINTENANCE, "127.0.0.1"),
                new CoordinatorBootstrapConfig.FeatureFlags(false, false, false, false,
                        false, false, false, false),
                CoordinatorBootstrapConfig.QueryConfig.defaults(),
                CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), null, null, null);
        assertThatThrownBy(() -> new CoordinatorBootstrap(config, null, deployment()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("query owner");
    }

    @Test
    void missingDurableOwnersDoNotOpenStageChannel() {
        var owner = query();
        try {
            assertThatThrownBy(() -> owner.startQualifiedCompaction(
                    deployment(), Optional.empty(), Optional.empty(), null))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("composition is unavailable");
        } finally {
            owner.shutdown();
        }
    }

    @Test
    void failedTransportDrainKeepsStageOperationsAliveAndAllowsShutdownRetry() throws Exception {
        var owner = query();
        // Model an opened transport from partial startup; it must be joined even if the
        // Worker host itself was not installed. No actual Worker resource is qualified by this test.
        var transportField = QueryBootstrap.class.getDeclaredField("compactionStageTransport");
        transportField.setAccessible(true);
        var stageClosedField = QueryBootstrap.class.getDeclaredField("compactionStageOperationsClosed");
        stageClosedField.setAccessible(true);
        var closes = new AtomicInteger();
        CoordinatorCompactionDeployment.StageControlLifetime transport = () -> {
            if (closes.incrementAndGet() == 1) throw new IllegalStateException("transport still draining");
        };
        transportField.set(owner, transport);
        try {
            assertThatThrownBy(owner::shutdown).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("transport still draining");
            assertThat(transportField.get(owner)).isSameAs(transport);
            assertThat(stageClosedField.getBoolean(owner)).isFalse();
            owner.shutdown();
            assertThat(transportField.get(owner)).isNull();
            assertThat(stageClosedField.getBoolean(owner)).isTrue();
            owner.shutdown();
            assertThat(closes).hasValue(2);
        } finally {
            owner.shutdown();
        }
    }

    private static QueryBootstrap query() {
        return new QueryBootstrap(CoordinatorBootstrapConfig.withDefaults("compaction", 0),
                new NoOpTracingProvider(), null, null, null, new ModuleIntegrationBootstrap(),
                null, ModelAuthorityFixtures.models());
    }

    private static CoordinatorCompactionDeployment deployment() {
        return new CoordinatorCompactionDeployment(target -> Optional.empty(),
                (worker, security, work) -> Optional.empty(),
                2, Duration.ofSeconds(30), operations -> {
                    throw new AssertionError("Unqualified composition must not open a transport");
                });
    }
}
