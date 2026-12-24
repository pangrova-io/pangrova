package org.pangrova.connector.paimon;

import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;

/** Immutable authenticated operation scope for an external SDK catalog index capability. */
record PaimonIndexScope(String tenant, String principal, String catalog, String schema) {
    PaimonIndexScope {
        if (tenant == null || tenant.isBlank() || principal == null || principal.isBlank()
                || catalog == null || catalog.isBlank() || schema == null || schema.isBlank()) {
            throw new SecurityException("Paimon index access requires an authenticated catalog/schema scope");
        }
    }

    static PaimonIndexScope capture(String catalog, ConnectorSession caller) {
        if (caller == null || !caller.getCatalog().filter(catalog::equals).isPresent()) {
            throw new SecurityException("Paimon index access requires its exact original catalog");
        }
        return new PaimonIndexScope(caller.getProperties().get("tenant_id"), caller.getUser(),
                catalog, caller.getSchema().orElse(null));
    }

    void require(String requestedCatalog, String requestedSchema) {
        if (!catalog.equals(requestedCatalog) || !schema.equals(requestedSchema)) {
            throw new SecurityException("Paimon index access differs from its authenticated catalog/schema");
        }
    }

    void require(PaimonTableHandle handle) {
        require(catalog, handle.schemaName());
    }
}
