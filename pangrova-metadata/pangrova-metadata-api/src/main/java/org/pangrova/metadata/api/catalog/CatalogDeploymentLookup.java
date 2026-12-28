package org.pangrova.metadata.api.catalog;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Optional;

/** Read-only authority for an exact immutable catalog deployment. */
@Experimental
@FunctionalInterface
public interface CatalogDeploymentLookup {
    /**
     * Empty means this exact deployment is absent. Propagate lookup failures and reject unavailable history.
     * Never substitute the current deployment for a requested incarnation and revision.
     */
    Optional<CatalogDescriptor> findCatalogDescriptorRevision(String name, String incarnationId, long revision);
}
