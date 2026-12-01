package org.pangrova.metadata.api.catalog;

import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogType;

import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Immutable descriptor for a registered catalog.
 *
 * <p>As a pure data model (value object), the record canonical constructor
 * is exempt from the ≤4 constructor param governance rule — it carries
 * no behavioural dependencies, only descriptive fields.</p>
 */
public record CatalogDescriptor(
        String name,
        CatalogType type,
        String provider,
        CatalogState state,
        Map<String, String> properties,
        String comment,
        Set<String> allowedTenants,
        String incarnationId,
        long revision,
        CatalogDeploymentUse deploymentUse) {

    /** Creates the first revision of a new catalog incarnation. */
    public CatalogDescriptor(
            String name,
            CatalogType type,
            String provider,
            CatalogState state,
            Map<String, String> properties,
            String comment,
            Set<String> allowedTenants) {
        this(name, type, provider, state, properties, comment, allowedTenants,
                UUID.randomUUID().toString(), 1, CatalogDeploymentUse.SERVING);
    }

    /** Existing serving declarations keep their original lifecycle and wire contract. */
    public CatalogDescriptor(String name, CatalogType type, String provider, CatalogState state,
            Map<String, String> properties, String comment, Set<String> allowedTenants,
            String incarnationId, long revision) {
        this(name, type, provider, state, properties, comment, allowedTenants,
                incarnationId, revision, CatalogDeploymentUse.SERVING);
    }

    public CatalogDescriptor {
        checkNotNull(name, "name must not be null");
        checkNotNull(type, "type must not be null");
        checkNotNull(provider, "provider must not be null");
        checkNotNull(state, "state must not be null");
        checkNotNull(deploymentUse, "deployment use must not be null");
        if (deploymentUse == CatalogDeploymentUse.PRIVATE_RETAINED_METADATA
                && (type != CatalogType.CONNECTOR || !"paimon".equals(provider))) {
            throw new IllegalArgumentException("Private retained metadata requires an authoritative Paimon descriptor");
        }
        properties = properties == null ? Map.of() : Map.copyOf(properties);
        comment = comment == null ? "" : comment;
        allowedTenants = allowedTenants == null ? Set.of() : Set.copyOf(allowedTenants);
        if (incarnationId == null || incarnationId.isBlank()) {
            throw new IllegalArgumentException("incarnationId must not be blank");
        }
        if (revision <= 0) {
            throw new IllegalArgumentException("revision must be positive");
        }
    }

    /** Compare the declaration without conflating it with a live deployment identity. */
    public boolean sameDefinition(CatalogDescriptor other) {
        return other != null && name.equals(other.name) && type == other.type && provider.equals(other.provider)
                && state == other.state && properties.equals(other.properties) && comment.equals(other.comment)
                && allowedTenants.equals(other.allowedTenants) && deploymentUse == other.deploymentUse;
    }

    /** The immutable revision that created a catalog handle or background operation. */
    public CatalogDeploymentIdentity identity() {
        return new CatalogDeploymentIdentity(name, incarnationId, revision);
    }
}
