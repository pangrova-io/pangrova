package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;

import java.util.Objects;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Joined descriptor and exact active publication identity, never a pending build. */
@Experimental
public record PublishedIndexCandidate(IndexDescriptor descriptor, String sourceId,
                                      String sourceSnapshot, String artifactType, IndexGenerationFormat format) {

    public PublishedIndexCandidate {
        Objects.requireNonNull(descriptor, "descriptor");
        Objects.requireNonNull(format, "format");
        requireText(sourceId, "sourceId");
        requireText(sourceSnapshot, "sourceSnapshot");
        requireText(artifactType, "artifactType");
        if (descriptor.state() != IndexState.READY || !sourceSnapshot.equals(descriptor.lastIndexedSnapshotId())) {
            throw new IllegalArgumentException("Candidate does not match a READY descriptor's publication snapshot");
        }
    }
}
