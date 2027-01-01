package org.pangrova.metadata.catalog.registry;

import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.cache.MetadataCache;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;

import java.util.List;

/**
 * Applies exactly the registry owner's verified baseline or journal delta to local handles.
 * It grants neither storage access nor permission to publish catalog changes.
 */
public interface VerifiedCatalogRoster {
    /**
     * Local lease only. The calling data owner must have authorized this actual query and table;
     * acquiring metadata is not a table-read grant or a Worker task-admission receipt.
     */
    ConnectorMetadata borrowVerifiedMetadata(CatalogDescriptor selected, ConnectorSession session);

    DivergenceReport reconcileVerifiedRoster(List<CatalogDescriptor> descriptors, int maximumCatalogs,
            MetadataCache cache);

    DivergenceReport reconcileVerifiedChanges(List<CatalogDescriptor> descriptors, int maximumCatalogs,
            MetadataCache cache);

    /**
     * Result of converging already selected local descriptors.
     *
     * @param loaded     catalog names that were loaded from the store (peer-added)
     * @param removed    catalog names that were removed from local registry (peer-dropped)
     * @param loadFailed catalog names that failed to load (isolated, did not block others)
     */
    record DivergenceReport(List<String> loaded, List<String> removed, List<String> loadFailed) {
        /** Freezes the reconciliation result independently of the producer's working lists. */
        public DivergenceReport {
            loaded = List.copyOf(loaded);
            removed = List.copyOf(removed);
            loadFailed = List.copyOf(loadFailed);
        }

        /** Returns true if no divergence was found. */
        public boolean isEmpty() {
            return loaded.isEmpty() && removed.isEmpty() && loadFailed.isEmpty();
        }
    }
}
