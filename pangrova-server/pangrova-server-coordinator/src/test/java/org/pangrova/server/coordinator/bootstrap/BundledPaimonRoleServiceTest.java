package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class BundledPaimonRoleServiceTest {
    @Test
    void installedPaimonFormatAndFactoryHaveOneArtifactForBothRoles() {
        for (var role : ConnectorRole.values()) {
            try (var inventory = ConnectorPluginInventory.open(getClass().getClassLoader(), role, Optional.empty(),
                    ConnectorServiceContracts.INSTANCE)) {
                var factory = inventory.registry().require("paimon");
                var service = inventory.bundledService("paimon", PaimonCatalogFormat.class).orElseThrow();
                assertThat(service.getClass().getProtectionDomain().getCodeSource().getLocation())
                        .isEqualTo(factory.getClass().getProtectionDomain().getCodeSource().getLocation());
                assertThat(service.getClass().getClassLoader()).isSameAs(factory.getClass().getClassLoader());
            }
        }
    }
}
