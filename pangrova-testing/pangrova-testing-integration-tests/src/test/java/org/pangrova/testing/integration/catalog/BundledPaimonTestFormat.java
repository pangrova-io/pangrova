package org.pangrova.testing.integration.catalog;

import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;

import java.util.Optional;

/** Test-only bundled format discovery; the role inventory has no isolated loaders. */
final class BundledPaimonTestFormat {
    private BundledPaimonTestFormat() {}

    static Optional<PaimonCatalogFormat> load(ClassLoader loader) {
        try (var inventory = ConnectorPluginInventory.open(loader, ConnectorRole.COORDINATOR, Optional.empty(), ConnectorServiceContracts.INSTANCE)) {
            return inventory.bundledService("paimon", PaimonCatalogFormat.class);
        }
    }
}
