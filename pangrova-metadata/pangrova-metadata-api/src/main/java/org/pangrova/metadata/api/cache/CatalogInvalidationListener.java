package org.pangrova.metadata.api.cache;

import org.pangrova.common.api.annotation.Experimental;

/**
 * Callback fired by an invalidation consumer after applying a CATALOG
 * invalidation entry from the cross-coordinator {@code invalidation_log}.
 *
 * <p>The unified {@link MetadataCache} only holds table metadata, so a catalog
 * descriptor change leaves a peer's locally cached catalog handle untouched until
 * something reconciles it. This SAM is the wiring point that lets the cross-node
 * poller converge the local catalog registry on the same signal.</p>
 *
 * <p>Implementations may fail: the entry is then not acknowledged and the poller
 * re-applies it on the next tick, so a transient storage failure cannot leave a
 * peer permanently stale.</p>
 */
@FunctionalInterface
@Experimental
public interface CatalogInvalidationListener {

    /**
     * Invoked after the unified cache has dropped its entries for this catalog.
     * Implementations reconcile their own catalog state for the same name.
     *
     * @param catalog the catalog name carried by the invalidation entry
     */
    void onCatalogInvalidated(String catalog);
}
