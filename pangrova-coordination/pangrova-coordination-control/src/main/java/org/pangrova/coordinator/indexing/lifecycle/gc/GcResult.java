package org.pangrova.coordinator.indexing.lifecycle.gc;

/**
 * Observations from one index GC invocation.
 *
 * @param started whether the invocation passed the maintenance gate
 * @param orphanedCount obsolete index mapping rows retired (not physical deletion receipts)
 * @param purgedCount DROPPED indexes fully purged
 * @param scalarArtifactsReclaimed drained, pre-mapping files whose reclaim completed
 * @param mappedArtifactsReclaimed retired mapped files whose reclaim completed
 * @param mappingPagesVisited stale mapping pages visited
 * @param mappingRowsVisited physical mapping rows inspected, including ineligible rows
 * @param droppedPagesVisited descriptor maintenance pages visited
 */
public record GcResult(boolean started, int orphanedCount, int purgedCount,
        int scalarArtifactsReclaimed, int mappedArtifactsReclaimed,
        int mappingPagesVisited, int mappingRowsVisited, int droppedPagesVisited) {

    public GcResult {
        validateCounters(started, orphanedCount, purgedCount, scalarArtifactsReclaimed, mappedArtifactsReclaimed,
                mappingPagesVisited, mappingRowsVisited, droppedPagesVisited);
    }

    private static void validateCounters(boolean started, int... counts) {
        for (int count : counts) {
            if (count < 0) throw new IllegalArgumentException("GC counters must not be negative");
            if (!started && count != 0) {
                throw new IllegalArgumentException("Skipped GC cannot report visited or completed work");
            }
        }
    }

    public static final GcResult SKIPPED = new GcResult(false, 0, 0, 0, 0, 0, 0, 0);

    /** Number of file reclaim operations completed, not mapping rows retired. */
    public long artifactsReclaimed() {
        return (long) scalarArtifactsReclaimed + mappedArtifactsReclaimed;
    }
}
