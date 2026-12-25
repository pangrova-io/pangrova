package org.pangrova.metadata.catalog.registry;

import org.pangrova.metadata.api.catalog.ConnectorHandleFactory;
import org.pangrova.metadata.api.catalog.FederationHandleFactory;

/**
 * Installs already verified Meta cuts onto the actual connector/federation handles.
 * No PG repository, cached metadata authority, implicit read-through or catalog write port.
 * Readability is still decided by the selected Coordinator membership and per-query authority.
 */
public final class VerifiedCatalogInstallation extends LocalCatalogHandles implements AutoCloseable {
    private boolean closed;

    private VerifiedCatalogInstallation(ConnectorHandleFactory connectors, FederationHandleFactory federations) {
        super(connectors, federations);
    }

    public static VerifiedCatalogInstallation open(ConnectorHandleFactory connectors,
            FederationHandleFactory federations) {
        return new VerifiedCatalogInstallation(java.util.Objects.requireNonNull(connectors, "connector factory"),
                federations);
    }

    @Override
    synchronized void requireInstallable() {
        if (closed) throw new IllegalStateException("Verified catalog installation is closed");
    }

    @Override
    public void close() {
        synchronized (this) {
            closed = true;
            catalogs.values().forEach(this::markRetired);
            catalogs.clear();
            privateMetadata.clear();
        }
        retirements.closePending();
        synchronized (this) {
            if (!retired.isEmpty() || retirements.size() != 0) {
                throw new IllegalStateException("Verified catalog installation still owns borrowed or closing handles");
            }
        }
    }
}
