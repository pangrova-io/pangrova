package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.enums.IndexState;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/** Physical cleanup and verification of obsolete index generations. */
@Experimental
public interface IndexCleanup {
    /** Permanently deletes a dropped descriptor only after mappings and pending retirements have drained. */
    void purgeIndex(String indexId);

    /** Retires one bounded page under the exact dropped descriptor fence. */
    default DroppedMappingRetirement retireDroppedIndexMappingPage(String indexId, Instant expectedUpdatedAt,
            int expectedGeneration, int limit) {
        throw new UnsupportedOperationException("Durable dropped index mapping retirement is required");
    }

    enum MappingRetirementState {
        FENCE_CHANGED,
        MORE_MAPPINGS,
        DRAINED
    }

    record DroppedMappingRetirement(MappingRetirementState state, int retiredCount) {
        public DroppedMappingRetirement {
            java.util.Objects.requireNonNull(state, "state");
            if (retiredCount < 0 || (state == MappingRetirementState.FENCE_CHANGED && retiredCount != 0)) {
                throw new IllegalArgumentException("Invalid dropped mapping retirement");
            }
        }
    }

    /** Removes a single file mapping. */
    void removeIndexFileMapping(String indexId, String dataFilePath);

    /** Removes exactly the observed obsolete mappings under the expected descriptor fence.
     * The returned paths have no surviving mapping and a durable retirement handoff.
     * External deletion must use the separately polled retirement identity.
     */
    default OrphanRemoval removeOrphanMappings(String indexId, IndexState expectedState,
                                              int expectedGeneration, List<IndexFileMapping> mappings) {
        throw new UnsupportedOperationException("Exact generation-fenced mapping removal is required");
    }

    record OrphanRemoval(int mappingsRemoved, Set<String> pathsToDelete) {
        public OrphanRemoval {
            pathsToDelete = Set.copyOf(pathsToDelete);
        }
    }

    /** Immutable receipt identity; the stored scope and source path authorize only the original artifact. */
    record MappedArtifactRetirement(UUID retirementId, String indexId, String tenantId, String catalogName,
                                    String schemaName, String tableName, String dataFilePath,
                                    String artifactPath, int retiredGeneration) {}

    /** Fair, bounded durable selection of pending mapped artifact retirements. */
    default List<MappedArtifactRetirement> pollMappedArtifactRetirements(int limit) {
        return List.of();
    }

    /** Confirms the exact retirement still has no references under its original descriptor scope. */
    default boolean beginMappedArtifactReclaim(MappedArtifactRetirement retirement) {
        throw new UnsupportedOperationException("Durable mapped artifact retirement is required");
    }

    /** Records confirmed deletion while retaining the permanent physical-path reuse fence. */
    default void completeMappedArtifactReclaim(MappedArtifactRetirement retirement) {
        throw new UnsupportedOperationException("Durable mapped artifact retirement is required");
    }

    default boolean hasPendingMappedArtifactRetirements(String indexId) {
        return false;
    }

    /** Marks mappings as orphaned for GC cleanup. */
    void markOrphanedByDataFiles(String indexId, List<String> dataFilePaths);

    /**
     * Loads one bounded primary-key window, returning the stale candidates
     * and the last visited ID even when all visited rows are ineligible.
     */
    default StaleMappingPage loadStaleMappingPage(long olderThanMillis, Instant createdBefore, int limit) {
        throw new UnsupportedOperationException("Durable stale mapping scans are unavailable");
    }

    /** Advances the durable scan only after handling the page; false indicates earlier advancement. */
    default boolean completeStaleMappingPage(StaleMappingPage page) {
        throw new UnsupportedOperationException("Durable stale mapping scans are unavailable");
    }

    record StaleMappingPage(long revision, long upperMappingId, long lastVisitedId,
            int visitedCount, List<IndexFileMapping> candidates, boolean exhausted) {
        public StaleMappingPage {
            candidates = List.copyOf(candidates);
            if (revision < 0 || upperMappingId < 0 || lastVisitedId < 0 || lastVisitedId > upperMappingId
                    || visitedCount < 0 || candidates.size() > visitedCount
                    || (!exhausted && (visitedCount == 0 || lastVisitedId == 0))) {
                throw new IllegalArgumentException("Invalid stale mapping scan page");
            }
        }
    }

    /** Updates lastVerifiedAt for GC scan confirmation. */
    void updateLastVerifiedAt(String indexId, String dataFilePath, long timestamp);

    /** Deletes file mappings for generations <= maxGeneration. */
    default void deleteFileMappingsByGeneration(String indexId, int maxGeneration) {
        throw new UnsupportedOperationException("Generation cleanup unavailable");
    }
}
