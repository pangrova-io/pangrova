package org.pangrova.materialization.api.port;

import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationObject;

/**
 * Result of an idempotent publication.
 *
 * @param object current object header
 * @param generation original positive publication result, possibly historical on replay
 * @param newlyPublished true only when this command advanced the actual current head
 */
public record PublicationResult(MaterializationObject object, Generation generation, boolean newlyPublished) {

    public PublicationResult {
        if (object == null || generation == null) {
            throw new IllegalArgumentException("object and generation must not be null");
        }
        generation.requirePublicationResult(object, newlyPublished);
    }
}
