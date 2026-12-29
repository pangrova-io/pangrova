package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.governance.api.lineage.LineageBackendFactory;

import java.util.ServiceLoader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Missing authoritative outbox ownership must fail before the delivery worker is started. */
class GovernanceStoreInitializationIntegrationTest {
    @Test
    void durableDeliveryNeverStartsAnUnownedLineageConsumer() {
        var defaults = CoordinatorBootstrapConfig.withDefaults("governance-init", 0);
        var config = new CoordinatorBootstrapConfig(defaults.core(),
                new CoordinatorBootstrapConfig.FeatureFlags(false, false, false, false, true, false, false, false),
                defaults.query(), defaults.transport(), defaults.workerHealth(), null, null, null);
        var providers = ServiceLoader.load(LineageBackendFactory.class);
        try (var modules = new ModuleIntegrationBootstrap()) {
            assertThatThrownBy(() -> modules.startGovernance(config, () ->
                    LineageBackendConfiguration.createEmitter("HTTP", "cluster", null, providers)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("metadata outbox");
            assertThat(modules.getLineageEmitter()).isNull();
            modules.startGovernance(config, () -> LineageBackendConfiguration.createEmitter("LOG", "cluster",
                    null, providers));
            assertThat(modules.getLineageEmitter()).isNotNull();
        }
    }
}
