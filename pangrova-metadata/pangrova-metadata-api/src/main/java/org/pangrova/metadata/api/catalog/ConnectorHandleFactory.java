package org.pangrova.metadata.api.catalog;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.api.annotation.Internal;

/**
 * Factory for creating connector-backed catalog handles.
 */
@FunctionalInterface
@Experimental
public interface ConnectorHandleFactory {
    CatalogHandle create(CatalogDescriptor descriptor);

    /** Host-only discovery must precede any SDK lookup. Ordinary factories have no external route. */
    @Internal
    default java.util.Optional<ExternalIcebergReadDiscovery> externalIcebergReadDiscovery(
            CatalogDescriptor descriptor) {
        return java.util.Optional.empty();
    }

    /** The exact registration read is independent of managed metadata and Worker permissions. */
    @Internal
    default java.util.Optional<org.pangrova.connector.api.metadata.ExternalRegistrationReadDiscovery>
            externalRegistrationReadDiscovery(CatalogDescriptor descriptor) {
        return java.util.Optional.empty();
    }

    /** Derives a new durable declaration from the installed role before publication. */
    @Internal
    default CatalogDescriptor sealForPublication(CatalogDescriptor descriptor) {
        return descriptor;
    }

    /** Validates a nonserving declaration only through its installed authoritative format owner. */
    @Internal
    default void verifyPrivateMetadata(CatalogDescriptor descriptor) {
        throw new IllegalStateException("No installed private metadata authority for '" + descriptor.name() + "'");
    }
}
