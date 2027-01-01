package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;

import java.time.Instant;

/** Atomic activation and lookup of immutable published generations. */
@Experimental
public interface IndexPublications {
    /** Atomically validates and activates one complete immutable generation. */
    IndexGenerationManifest publishIndexGeneration(IndexPublicationRequest request);

    /**
     * Retires the exact native publication after verified source snapshot drift.
     * A concurrent descriptor or manifest change (including a staging build) makes
     * the operation a no-op. Existing retained readers are not released.
     */
    default boolean retireNativeGenerationForSourceDrift(
            IndexDescriptor expected, IndexGenerationManifest active,
            String currentSnapshot, Instant timestamp) {
        throw new UnsupportedOperationException("Native generation retirement is required");
    }

    /**
     * Observes complete scalar mapping metadata and the exact expected ACTIVE manifest
     * in one repeatable-read snapshot. Unsupported stores cannot prove coverage.
     */
    default ScalarGenerationCoverage inspectScalarGeneration(IndexGenerationManifest expected) {
        throw new UnsupportedOperationException("Exact scalar publication metadata proof is required");
    }
}
