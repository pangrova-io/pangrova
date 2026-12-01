package org.pangrova.materialization.usecase;

import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationObject;

/**
 * Result of a create or refresh command.
 *
 * @param object current object header, never recreated from an old receipt
 * @param generation exact command result generation, possibly historical on a verified replay
 * @param newlyPublished true only when this command advanced the current published head
 */
public record MaterializationOutcome(
        MaterializationObject object,
        Generation generation,
        boolean newlyPublished) {

    public MaterializationOutcome {
        if (object == null || generation == null) {
            throw new IllegalArgumentException("object and generation must not be null");
        }
        generation.requirePublicationResult(object, newlyPublished);
    }
}
