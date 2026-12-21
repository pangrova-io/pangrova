package org.pangrova.connector.paimon;

import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;

/** Stable incarnation evidence from the original accepted table root, never an SDK-synthesized UUID. */
final class PaimonRetainedPhysicalOwners {
    private PaimonRetainedPhysicalOwners() {}

    static PhysicalSourceOwner owner(PaimonRetainedPublication.Root root) {
        return PaimonServingCatalog.physicalOwner(root);
    }
}
