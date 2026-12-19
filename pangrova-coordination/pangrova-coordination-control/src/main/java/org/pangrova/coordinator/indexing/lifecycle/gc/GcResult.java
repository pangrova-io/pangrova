package org.pangrova.coordinator.indexing.lifecycle.gc;

import java.util.Objects;

/**
 * Observations from one index GC invocation.
 *
 * @param started whether the invocation passed the maintenance gate
 * @param orphanedCount obsolete index mapping rows retired (not physical deletion receipts)
 * @param scalarArtifactsReclaimed drained, pre-mapping files whose reclaim completed
 * @param mappedArtifactsReclaimed retired mapped files whose reclaim completed
 * @param mappingPagesVisited stale mapping pages visited
 * @param mappingRowsVisited physical mapping rows inspected, including ineligible rows
 * @param dropped dropped descriptor maintenance progress
 */
public record GcResult(boolean started, int orphanedCount, int scalarArtifactsReclaimed,
        int mappedArtifactsReclaimed, int mappingPagesVisited, int mappingRowsVisited, DroppedProgress dropped) {

    public GcResult {
        Objects.requireNonNull(dropped, "dropped");
        validateCounters(orphanedCount, scalarArtifactsReclaimed, mappedArtifactsReclaimed,
                mappingPagesVisited, mappingRowsVisited);
        if (!started && (orphanedCount != 0 || scalarArtifactsReclaimed != 0
                || mappedArtifactsReclaimed != 0 || mappingPagesVisited != 0 || mappingRowsVisited != 0
                || !dropped.isEmpty())) {
            throw new IllegalArgumentException("Skipped GC cannot report visited or completed work");
        }
    }

    /** Dropped descriptor work and outcome counts; expected waits are not failures. */
    public record DroppedProgress(int purgedCount, int pagesVisited,
            int mappingsRetired, int deferredCount, int failedCount) {
        public DroppedProgress {
            if (purgedCount < 0 || pagesVisited < 0 || mappingsRetired < 0
                    || deferredCount < 0 || failedCount < 0) {
                throw new IllegalArgumentException("GC counters must not be negative");
            }
        }

        private boolean isEmpty() {
            return purgedCount == 0 && pagesVisited == 0 && mappingsRetired == 0
                    && deferredCount == 0 && failedCount == 0;
        }
    }

    private static void validateCounters(int... counts) {
        for (int count : counts) {
            if (count < 0) throw new IllegalArgumentException("GC counters must not be negative");
        }
    }

    public static final GcResult SKIPPED = new GcResult(false, 0, 0, 0, 0, 0,
            new DroppedProgress(0, 0, 0, 0, 0));

    public int purgedCount() {
        return dropped.purgedCount();
    }

    public int droppedPagesVisited() {
        return dropped.pagesVisited();
    }

    /** Number of file reclaim operations completed, not mapping rows retired. */
    public long artifactsReclaimed() {
        return (long) scalarArtifactsReclaimed + mappedArtifactsReclaimed;
    }
}
