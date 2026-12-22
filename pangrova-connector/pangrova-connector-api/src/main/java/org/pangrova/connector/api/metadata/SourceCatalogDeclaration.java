package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Unresolved, immutable configuration and access declaration of one exact source catalog deployment. */
@Experimental
public record SourceCatalogDeclaration(SourceCatalogDeployment deployment, String provider,
        Map<String, String> properties, Set<String> allowedTenants, ConnectorStorageContract storageContract) {

    /** Provider initialization values, not the raw declaration used to verify the original deployment identity. */
    public Map<String, String> providerProperties() {
        return ConnectorCatalogProperties.forProvider(properties);
    }

    /** Historical unsealed source declaration. */
    public SourceCatalogDeclaration(SourceCatalogDeployment deployment, String provider,
            Map<String, String> properties, Set<String> allowedTenants) {
        this(deployment, provider, properties, allowedTenants, null);
    }

    public SourceCatalogDeclaration {
        Objects.requireNonNull(deployment);
        if (provider == null || provider.isBlank()) throw new IllegalArgumentException("Catalog provider is required");
        if (storageContract != null && !provider.equals(storageContract.provider())) {
            throw new IllegalArgumentException("Storage contract does not belong to the source declaration");
        }
        properties = Map.copyOf(properties);
        allowedTenants = Set.copyOf(allowedTenants);
    }
}
