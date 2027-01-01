package org.pangrova.ai.control.model;

import org.pangrova.ai.api.model.AiModelCatalogDescriptor;

import java.util.Objects;

/** Immutable catalog identity captured before resolving an ALTER deployment. */
public record AiModelAlterTarget(AiModelCatalogDescriptor descriptor, String incarnationId) {
    public AiModelAlterTarget {
        Objects.requireNonNull(descriptor, "descriptor must not be null");
        if (incarnationId == null || incarnationId.isBlank()) {
            throw new IllegalArgumentException("incarnationId must not be blank");
        }
    }
}
