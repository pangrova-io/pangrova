package org.pangrova.metadata.api.catalog;

import org.pangrova.connector.api.metadata.ConnectorCatalogProperties;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Names one existing profile revision as catalog metadata. This is neither a grant nor evidence
 * of a writable route; consumers must independently use the original task and provider contracts.
 * The catalog declaration's existing fingerprint commits these three non-secret properties.
 */
public record CatalogArtifactProfileReference(String name, UUID incarnation, long revision) {
    public static final String NAME = ConnectorCatalogProperties.ARTIFACT_PROFILE_NAME;
    public static final String INCARNATION = ConnectorCatalogProperties.ARTIFACT_PROFILE_INCARNATION;
    public static final String REVISION = ConnectorCatalogProperties.ARTIFACT_PROFILE_REVISION;

    public CatalogArtifactProfileReference {
        if (name == null || name.isBlank() || incarnation == null || revision <= 0) {
            throw new IllegalArgumentException("Artifact profile reference requires a name, incarnation and revision");
        }
    }

    static Optional<CatalogArtifactProfileReference> from(Map<String, String> properties) {
        String name = properties.get(NAME);
        String incarnation = properties.get(INCARNATION);
        String revision = properties.get(REVISION);
        if (name == null && incarnation == null && revision == null) return Optional.empty();
        if (name == null || incarnation == null || revision == null) {
            throw new IllegalArgumentException("Artifact profile reference must include all three identity fields");
        }
        try {
            UUID id = UUID.fromString(incarnation);
            long number = Long.parseLong(revision);
            if (id.toString().equals(incarnation) && Long.toString(number).equals(revision)) {
                return Optional.of(new CatalogArtifactProfileReference(name, id, number));
            }
        } catch (IllegalArgumentException ignored) {
            // A malformed declaration must not quietly become a current-name lookup.
        }
        throw new IllegalArgumentException("Invalid canonical artifact storage profile identity");
    }
}
