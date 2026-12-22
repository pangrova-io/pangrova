package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectScope;

import java.util.Objects;
import java.util.Optional;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Exact selected scalar source and publication identity for query artifact lookup. */
@Experimental
public record IndexFileSelection(int generation, String sourceSnapshot, String sourceIdentity, IndexType indexType,
        Optional<ObjectScope> objectScope) {

    /** Without a selected catalog deployment only local artifacts can qualify. */
    public IndexFileSelection(int generation, String sourceSnapshot, String sourceIdentity, IndexType indexType) {
        this(generation, sourceSnapshot, sourceIdentity, indexType, Optional.empty());
    }

    public IndexFileSelection {
        if (generation < 0) {
            throw new IllegalArgumentException("generation must be non-negative");
        }
        Objects.requireNonNull(objectScope, "objectScope");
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
