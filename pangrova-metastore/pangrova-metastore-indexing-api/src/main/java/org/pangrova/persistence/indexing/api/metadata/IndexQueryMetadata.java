package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Read-only published index metadata consumed by query planning and split pruning. */
@Experimental
public interface IndexQueryMetadata {
    /** Lists indexes owned by one tenant for a given table. */
    List<IndexDescriptor> findIndexesByTable(
            String tenantId, String catalog, String schema, String table);

    /**
     * Exact READY candidates whose active publication belongs to the selected
     * snapshot. Stores unable to prove this contract fail closed.
     */
    default List<PublishedIndexCandidate> findPublishedIndexCandidates(
            String tenantId, String catalog, String schema, String table,
            String sourceSnapshot, List<String> columns) {
        return List.of();
    }

    /**
     * Reads mappings and their ACTIVE manifests from one consistent database snapshot.
     * A selection matches its exact generation, selected source identity, opaque snapshot,
     * scalar index type and the complete current scalar format. An immutable artifact may have been reused from an
     * earlier generation under the publication's proven value contract.
     * Missing or superseded selections return no mappings. This read grants no retention lease.
     */
    default Map<String, Map<String, IndexFileMapping>> batchGetIndexArtifacts(
            Map<String, IndexFileSelection> selections, List<String> dataFilePaths) {
        throw new UnsupportedOperationException("Consistent published artifact selection is required");
    }

    /** Finds the active immutable generation manifest for an index. */
    Optional<IndexGenerationManifest> findActiveIndexGeneration(String indexId);
}
