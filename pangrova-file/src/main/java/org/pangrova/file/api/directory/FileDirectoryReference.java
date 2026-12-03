package org.pangrova.file.api.directory;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

import org.pangrova.common.api.annotation.Experimental;

/** Exact Stage definition and published directory observation generation. */
@Experimental
public record FileDirectoryReference(UUID spaceId, Instant definitionRevision, UUID generationId) {
    public FileDirectoryReference {
        Objects.requireNonNull(spaceId, "spaceId");
        Objects.requireNonNull(definitionRevision, "definitionRevision");
        Objects.requireNonNull(generationId, "generationId");
    }
}
