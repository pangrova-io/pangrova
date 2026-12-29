package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

class CoordinatorMaintenanceCompositionTest {
    @Test
    void queryRoleDoesNotRequireTheOptionalMaintenanceScheduler() {
        var catalogs = new CatalogRegistry(memoryTableStores(), null);
        var config = config(CoordinatorDeploymentRole.QUERY, false);
        try (var modules = new ModuleIntegrationBootstrap()) {
            var lease = new InMemoryDistributedLease();
            modules.bindTableMaintenanceLease(lease);
            modules.setCatalogRegistry(catalogs);

            var owner = modules.controlledMaintenance(catalogs, config.coordinatorId());
            modules.startStreaming(config, () -> null);
            assertThat(modules.tableMaintenanceLease()).isSameAs(lease);
            assertThat(modules.getMaintenanceScheduler()).isNull();
            assertThat(modules.controlledMaintenance(catalogs, config.coordinatorId())).isSameAs(owner);
        }
    }

    @Test
    void manualAndScheduledMaintenanceShareExactlyOneOwnerRegardlessOfStartupOrder() {
        var catalogs = new CatalogRegistry(memoryTableStores(), null);
        var config = config(CoordinatorDeploymentRole.COMBINED, true);
        for (boolean queryFirst : new boolean[] {true, false}) {
            try (var modules = new ModuleIntegrationBootstrap()) {
                var lease = new InMemoryDistributedLease();
                modules.bindTableMaintenanceLease(lease);
                modules.setCatalogRegistry(catalogs);
                if (!queryFirst) modules.startStreaming(config, () -> null);
                var owner = modules.controlledMaintenance(catalogs, config.coordinatorId());
                if (queryFirst) modules.startStreaming(config, () -> null);

                assertThat(modules.tableMaintenanceLease()).isSameAs(lease);
                assertThat(modules.getMaintenanceScheduler()).isNotNull();
                assertThat(modules.controlledMaintenance(catalogs, config.coordinatorId())).isSameAs(owner);
            }
        }
    }

    @Test
    void activeMaintenanceCannotChangeAuthorityOrBeReopenedAfterClose() {
        var catalogs = new CatalogRegistry(memoryTableStores(), null);
        var otherCatalogs = new CatalogRegistry(memoryTableStores(), null);
        var lease = new InMemoryDistributedLease();
        var modules = new ModuleIntegrationBootstrap();
        try (modules) {
            modules.bindTableMaintenanceLease(lease);
            modules.controlledMaintenance(catalogs, "coordinator");
            modules.bindTableMaintenanceLease(lease);
            assertThatThrownBy(() -> modules.bindTableMaintenanceLease(new InMemoryDistributedLease()))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> modules.setCatalogRegistry(otherCatalogs))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> modules.controlledMaintenance(otherCatalogs, "coordinator"))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> modules.controlledMaintenance(catalogs, "coordinator"))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> modules.installWorkerCompaction(null))
                .isInstanceOf(IllegalStateException.class);
    }

    private static CoordinatorBootstrapConfig config(CoordinatorDeploymentRole role, boolean streaming) {
        return new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig("coordinator", 0,
                        CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS, role, "127.0.0.1"),
                new CoordinatorBootstrapConfig.FeatureFlags(false, false, false, streaming,
                        false, false, false, false),
                CoordinatorBootstrapConfig.QueryConfig.defaults(),
                CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), null, null, null);
    }
}
