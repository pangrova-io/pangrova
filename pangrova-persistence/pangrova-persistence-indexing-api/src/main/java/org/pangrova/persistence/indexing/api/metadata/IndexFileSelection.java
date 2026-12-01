package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.enums.IndexType;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Exact selected scalar source and publication identity for query artifact lookup. */
@Experimental
public record IndexFileSelection(int generation, String sourceSnapshot, String sourceIdentity, IndexType indexType) {

    public IndexFileSelection {
        if (generation < 0) {
            throw new IllegalArgumentException("generation must be non-negative");
        }
        requireText(sourceSnapshot, "sourceSnapshot");
        requireText(sourceIdentity, "sourceIdentity");
        if (indexType == null || indexType.requiresNativeArtifact()) {
            throw new IllegalArgumentException("Exact file artifact selection requires a scalar index type");
        }
    }

    /** Exact membership after the storage reader has qualified the complete current scalar format. */
    public boolean matchesQualifiedPublication(int publishedGeneration, String publishedSnapshot,
            String publishedSource, String artifactType) {
        return publishedGeneration == generation && sourceSnapshot.equals(publishedSnapshot)
                && sourceIdentity.equals(publishedSource) && indexType.name().equals(artifactType);
    }
}
