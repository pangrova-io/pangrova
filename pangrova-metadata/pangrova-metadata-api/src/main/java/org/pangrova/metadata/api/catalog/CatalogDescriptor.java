package org.pangrova.metadata.api.catalog;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogDeploymentUse;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.connector.api.metadata.ConnectorStorageContract;
import org.pangrova.connector.api.metadata.ConnectorCatalogProperties;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;

import java.util.Map;
import java.util.Optional;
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
        CatalogDeploymentUse deploymentUse,
        ConnectorStorageContract storageContract) {

    /** Historical declarations have no separate storage-contract seal. */
    public CatalogDescriptor(String name, CatalogType type, String provider, CatalogState state,
            Map<String, String> properties, String comment, Set<String> allowedTenants,
            String incarnationId, long revision, CatalogDeploymentUse deploymentUse) {
        this(name, type, provider, state, properties, comment, allowedTenants,
                incarnationId, revision, deploymentUse, null);
    }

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
        if (storageContract != null
                && (type != CatalogType.CONNECTOR || !provider.equals(storageContract.provider()))) {
            throw new IllegalArgumentException("Storage contract does not belong to the connector declaration");
        }
        if (deploymentUse == CatalogDeploymentUse.PRIVATE_RETAINED_METADATA
                && (type != CatalogType.CONNECTOR || !ConnectorFormat.PAIMON.connectorId().equals(provider))) {
            throw new IllegalArgumentException("Private retained metadata requires an authoritative Paimon descriptor");
        }
        properties = properties == null ? Map.of() : Map.copyOf(properties);
        CatalogArtifactProfileReference.from(properties);
        comment = comment == null ? "" : comment;
        allowedTenants = allowedTenants == null ? Set.of() : Set.copyOf(allowedTenants);
        if (incarnationId == null || incarnationId.isBlank()) {
            throw new IllegalArgumentException("incarnationId must not be blank");
        }
        if (revision <= 0) {
            throw new IllegalArgumentException("revision must be positive");
        }
    }

    /** A declared immutable artifact destination reference, never an admission or a serving route. */
    public Optional<CatalogArtifactProfileReference> artifactProfileReference() {
        return CatalogArtifactProfileReference.from(properties);
    }

    /** Configuration for provider initialization only. Keep properties() for the raw deployment fingerprint. */
    public Map<String, String> providerProperties() {
        return ConnectorCatalogProperties.forProvider(properties);
    }

    /** The complete original declaration used for provider admission and deployment fingerprints. */
    public SourceCatalogDeclaration sourceDeclaration() {
        return new SourceCatalogDeclaration(new SourceCatalogDeployment(name, incarnationId, revision),
                provider, properties, allowedTenants, storageContract);
    }

    /** Seals a new revision from the actual installed role; never replaces an existing seal. */
    public CatalogDescriptor withStorageContract(ConnectorStorageContract installed) {
        checkNotNull(installed, "installed storage contract is required");
        if (storageContract != null) {
            if (!storageContract.equals(installed)) {
                throw new IllegalArgumentException(
                        "Catalog storage contract identity does not match the installed role");
            }
            return this;
        }
        return new CatalogDescriptor(name, type, provider, state, properties, comment, allowedTenants,
                incarnationId, revision, deploymentUse, installed);
    }

    /** Compare user definitions, excluding derived storage seals and live deployment identities. */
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
