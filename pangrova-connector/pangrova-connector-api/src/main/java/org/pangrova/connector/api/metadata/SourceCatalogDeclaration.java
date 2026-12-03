package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Unresolved, immutable configuration and access declaration of one exact source catalog deployment. */
@Experimental
public record SourceCatalogDeclaration(SourceCatalogDeployment deployment, String provider,
        Map<String, String> properties, Set<String> allowedTenants) {
    public SourceCatalogDeclaration {
        Objects.requireNonNull(deployment);
        if (provider == null || provider.isBlank()) throw new IllegalArgumentException("Catalog provider is required");
        properties = Map.copyOf(properties);
        allowedTenants = Set.copyOf(allowedTenants);
    }
}
