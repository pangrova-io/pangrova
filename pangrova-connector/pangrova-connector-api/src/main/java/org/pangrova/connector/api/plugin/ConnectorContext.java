package org.pangrova.connector.api.plugin;

import org.pangrova.common.api.annotation.Stable;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.ExternalSourceRegistrationService;

import java.util.Optional;

/**
 * Provides initialization context to a connector during creation.
 *
 * <p>Workers do not expose coordinator-owned metadata control services. Their
 * connector instances may decode immutable handles but may not publish datasets.</p>
 */
@Stable(since = "1.0")
public interface ConnectorContext {
    /** Metadata-only Native control port, present only in the catalog owner process. */
    Optional<NativeDatasetControlPlane> nativeDatasetControlPlane();

    /** Independently qualified metadata-only external registration, unavailable by default. */
    default Optional<ExternalSourceRegistrationService> externalSourceRegistration() {
        return Optional.empty();
    }

    /** Sole durable source authority, available only in the catalog owner process. */
    default Optional<org.pangrova.connector.api.metadata.ManagedSourceCatalog> managedSourceCatalog() {
        return Optional.empty();
    }

    /**
     * Managed native table-catalog authority bound to this exact catalog
     * deployment, present only when the verified Meta descriptor selects
     * internal Meta managed ownership. External SDK catalogs stay external.
     */
    default Optional<org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority>
            managedTableCatalogAuthority() {
        return Optional.empty();
    }
}
