package org.pangrova.persistence.generation.api.generatedvalue;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Optional;
import org.pangrova.common.crypto.Sha256Digests;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Metadata sidecar for generated-column artifact identity and snapshot selection. */
@Experimental
public interface GeneratedValueBuildMetadataStore {

    /** Registers or refreshes a generated-column identity before durable build submission. */
    void register(GeneratedValueBuildDescriptor descriptor);

    /** Finds immutable publication metadata for internal inspection, without qualifying a query read. */
    Optional<GeneratedValueGenerationReference> findGeneration(
            String tenantId, String sourceId, String targetColumn, String sourceSnapshot);

    /** Selects only a publication of the exact protected declaration; conflicting published evidence fails closed. */
    Optional<GeneratedValueGenerationReference> findGenerationForDeclaration(
            String tenantId, String sourceId, String targetColumn, String sourceSnapshot,
            Declaration declaration);

    /** The canonical table and full declaration hashes already frozen by the connector read. */
    record Declaration(String catalog, String schema, String table, String schemaSha256,
            String generatedColumnsSha256) {
        public Declaration {
            requireText(catalog, "catalog");
            requireText(schema, "schema");
            requireText(table, "table");
            Sha256Digests.requireSha256(schemaSha256, "schemaSha256");
            Sha256Digests.requireSha256(generatedColumnsSha256, "generatedColumnsSha256");
        }
    }
}
