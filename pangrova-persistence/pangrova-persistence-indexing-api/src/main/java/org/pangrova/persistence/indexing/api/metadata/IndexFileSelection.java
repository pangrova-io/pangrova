package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import static org.pangrova.common.validation.Preconditions.requireText;

/** Exact selected scalar source and publication identity for query artifact lookup. */
@Experimental
public record IndexFileSelection(int generation, String sourceSnapshot, String sourceIdentity) {

    public IndexFileSelection {
        if (generation < 0) {
            throw new IllegalArgumentException("generation must be non-negative");
        }
        requireText(sourceSnapshot, "sourceSnapshot");
        requireText(sourceIdentity, "sourceIdentity");
    }

    /** All four identities are mandatory; there is no path-only or snapshot-only selection. */
    public boolean matchesPublication(int publishedGeneration, String publishedSnapshot,
                                      String publishedSource, String writerBuildId) {
        return IndexGenerationFormat.EXACT_SCALAR_SELECTED_SOURCE_WRITER.equals(writerBuildId)
                && publishedGeneration == generation
                && sourceSnapshot.equals(publishedSnapshot)
                && sourceIdentity.equals(publishedSource);
    }
}
