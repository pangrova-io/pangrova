package org.pangrova.persistence.generation.api.generatedvalue;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.enums.GenerationJobState;

import java.time.Instant;
import java.util.Objects;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Current progress of the authenticated subject's original generated value job. */
@Internal
public record GeneratedValueBuildStatus(String targetColumn, String sourceSnapshot,
        GenerationJobState state, int expectedPages, int completedPages, Instant updatedAt) {
    public GeneratedValueBuildStatus {
        requireText(targetColumn, "target column");
        requireText(sourceSnapshot, "source snapshot");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(updatedAt, "updated at");
        if (expectedPages < 0 || completedPages < 0 || completedPages > expectedPages) {
            throw new IllegalArgumentException("Invalid original generated job progress");
        }
    }
}
