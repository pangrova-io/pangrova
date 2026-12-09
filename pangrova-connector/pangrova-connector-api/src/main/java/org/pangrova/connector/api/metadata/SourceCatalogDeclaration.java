package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Unresolved, immutable configuration and access declaration of one exact source catalog deployment. */
@Experimental
public record SourceCatalogDeclaration(SourceCatalogDeployment deployment, String provider,
        Map<String, String> properties, Set<String> allowedTenants, ConnectorStorageContract storageContract) {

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
