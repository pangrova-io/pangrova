package org.pangrova.persistence.catalog.api.catalog;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;

import java.util.Optional;

/** Durable first-use authority, independent of the current SQL-owned catalog name. */
@Experimental
public interface CatalogStartupSeeds {
    /** Acknowledged first deployment, including its declared tenant policy and unresolved secret references. */
    Optional<CatalogDescriptor> findStartupSeed(String name);

    /** True for first publish, false for exact replay; errors are never converted into absence. */
    boolean seedCatalog(CatalogDescriptor declaration);
}
