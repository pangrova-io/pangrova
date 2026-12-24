package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.persistence.indexing.api.enums.MappingRetirementState;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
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

    /** Native generation evidence must be resolved before releasing source pins or purging metadata. */
    default boolean hasPendingNativeGenerationRetirement(String indexId) {
        return true; // A store without a Native retirement authority cannot admit purge.
    }

    /** Bounded discovery within the installed tenant; the original owner must claim and recheck before I/O. */
    default List<NativeRetiredPublication> pollNativeRetiredPublications(String tenantId, Instant cutoff, int limit) {
        return List.of();
    }

    record NativeRetiredPublication(String tenantId, String indexId, int generation, String pinOwner,
            String jobId, String sourceId, String snapshot, String manifestSha256) {
        public NativeRetiredPublication {
            if (java.util.stream.Stream.of(tenantId, indexId, pinOwner, jobId, sourceId, snapshot)
                    .anyMatch(value -> value == null || value.isBlank())
                    || generation < 0 || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(manifestSha256)) {
                throw new IllegalArgumentException("Incomplete retired Native index publication");
            }
        }
    }

    /** Reserve one bounded retry window on the existing source pin, without releasing it. */
    default boolean reserveNativeRetirementAttempt(NativeRetiredPublication publication, Runnable requireCurrent) {
        return false;
    }

    /** Discover only; the exact page still needs original route authorization and a durable reclaim handoff. */
    default Optional<List<NativeRetiredOutput>> readPendingNativeOutputs(NativeRetiredPublication publication,
            int limit, Runnable requireCurrent) {
        return Optional.empty();
    }

    /** Reserve the exact current output page after route authorization. This is not a provider absence receipt. */
    default boolean reserveNativeOutputReclaim(NativeRetiredPublication publication, int limit,
            List<NativeRetiredOutput> outputs, Runnable requireCurrent) {
        return false;
    }

    /** Record a complete reserved current page; no provider access takes place in the database transaction. */
    default boolean recordNativeOutputAbsence(NativeRetiredPublication publication, int limit,
            List<NativeOutputAbsence> observations, Instant now, Runnable requireCurrent) {
        return false;
    }

    /** Seal only the original finished job; snapshot release remains a distinct operation. */
    default boolean sealNativeRetirement(NativeRetiredPublication publication, Instant now, Runnable requireCurrent) {
        return false;
    }

    record NativeOutputCursor(String pageId, String objectId) {
        private static final int MAX_COORDINATE_LENGTH = 255;

        public NativeOutputCursor {
            if (java.util.stream.Stream.of(pageId, objectId)
                    .anyMatch(value -> value == null || value.isBlank() || value.length() > MAX_COORDINATE_LENGTH)) {
                throw new IllegalArgumentException("Invalid Native index output cursor");
            }
        }
    }

    record NativeRetiredOutput(NativeOutputCursor cursor, String opaqueUri, String checksumSha256,
            org.pangrova.common.file.ExactObjectRevision revision) {
        public NativeRetiredOutput {
            java.util.Objects.requireNonNull(cursor);
            java.util.Objects.requireNonNull(opaqueUri);
            java.util.Objects.requireNonNull(revision);
            if (!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(checksumSha256)) {
                throw new IllegalArgumentException("Original Native index output checksum is missing");
            }
        }
    }

    record NativeOutputAbsence(NativeRetiredPublication publication, NativeRetiredOutput output,
            org.pangrova.common.file.ExactObjectReclaimEvidence evidence) {
        public NativeOutputAbsence {
            java.util.Objects.requireNonNull(publication);
            java.util.Objects.requireNonNull(output);
            java.util.Objects.requireNonNull(evidence);
            if (!output.revision().equals(evidence.revision())
                    || !org.pangrova.common.crypto.Sha256Digests.equalSha256(
                            output.checksumSha256(), evidence.checksumSha256())) {
                throw new IllegalArgumentException("Retirement observation differs from the original Native output");
            }
        }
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
