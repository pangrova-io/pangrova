package org.pangrova.connector.api.metadata.table;

import org.pangrova.common.api.annotation.Experimental;

/** Canonical physical table incarnation evidence obtained by its connector during exact read selection. */
@Experimental
public record PhysicalSourceOwner(String identity) {

    public PhysicalSourceOwner {
        if (identity == null || !identity.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Physical source owner requires a canonical SHA-256 identity");
        }
    }
}
