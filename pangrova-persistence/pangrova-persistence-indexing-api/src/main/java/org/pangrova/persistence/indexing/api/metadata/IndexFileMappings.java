package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import java.util.List;
import java.util.Set;

/** Fenced writes and reads of data-file to index-artifact mappings. */
@Experimental
public interface IndexFileMappings {
    /**
     * Registers one mapping in a currently buildable, unpublished generation.
     * The same claim and publication fences apply to a single mapping as to a batch.
     * @throws IllegalStateException if the generation is no longer writable
     */
    default void registerIndexFile(String attemptOwner, IndexFileMapping mapping) {
        batchRegisterIndexFiles(attemptOwner, List.of(mapping));
    }

    /**
     * Atomically registers mappings for one index and generation, serialized with publication.
     * The writer must lock and verify the current build claim against attemptOwner within the
     * mapping transaction and retain the lock through commit. Expiration and release serialize
     * with the insert. A failed batch leaves no prefix. Published generations reject writes.
     *
     * @throws IllegalArgumentException if mappings belong to different indexes or generations
     * @throws IllegalStateException if the generation is no longer writable
     */
    void batchRegisterIndexFiles(String attemptOwner, List<IndexFileMapping> mappings);

    /**
     * Copies reusable immutable objects into a staging generation and excludes
     * data files removed by the source-table commit. Returns copied object count.
     * Source must be the active published generation, and target must have a BUILDING
     * reservation. State validation, copy and exclusions share one transaction,
     * serialized with publication. Implementations must not emulate this with separate reads/writes.
     */
    default long copyIndexGenerationMappings(
            String indexId,
            int sourceGeneration,
            int targetGeneration,
            List<String> excludedDataFiles) {
        throw new UnsupportedOperationException("Atomic generation-fenced mapping copy is required");
    }

    /** Returns all file mappings for an index. */
    List<IndexFileMapping> getIndexFileMappings(String indexId);

    /** Reads only source file paths from one exact index generation for maintenance. */
    Set<String> getIndexedDataFilePaths(String indexId, int generation);
}
