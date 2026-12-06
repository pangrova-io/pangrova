package org.pangrova.coordinator.maintenance;

import java.time.Instant;

/**
 * Outcome counters of one unified garbage-collection pass.
 *
 * @param indexOrphaned    orphaned index file mappings cleaned
 * @param indexPurged      DROPPED indexes fully purged
 * @param materializationCollected materialization generations physically collected
 * @param materializationFailed    materialization generations whose collection failed
 * @param filesReclaimed   orphaned FILE entries reclaimed
 * @param snapshotsExpired snapshots expired from retained sets
 * @param startedAt        instant the pass began
 * @param finishedAt       instant the pass completed
 */
public record GcCoordinatorReport(int indexOrphaned, int indexPurged,
        int materializationCollected, int materializationFailed,
        int filesReclaimed, int snapshotsExpired,
        Instant startedAt, Instant finishedAt) {

    public GcCoordinatorReport {
        if (indexOrphaned < 0 || indexPurged < 0
                || materializationCollected < 0 || materializationFailed < 0
                || filesReclaimed < 0 || snapshotsExpired < 0) {
            throw new IllegalArgumentException("GC counters must not be negative");
        }
        if (startedAt == null || finishedAt == null) {
            throw new IllegalArgumentException("timestamps must not be null");
        }
    }

    /** Total items physically reclaimed across all GC domains. */
    public int totalReclaimed() {
        return indexOrphaned + indexPurged + materializationCollected
                + filesReclaimed + snapshotsExpired;
    }

    /** Total duration of the pass. */
    public java.time.Duration duration() {
        return java.time.Duration.between(startedAt, finishedAt);
    }

    /** True when no work was performed and no failures occurred. */
    public boolean isEmpty() {
        return totalReclaimed() == 0 && materializationFailed == 0;
    }

    /** An empty report for skipped or no-op cycles. */
    public static GcCoordinatorReport skipped(Instant at) {
        return new GcCoordinatorReport(0, 0, 0, 0, 0, 0, at, at);
    }
}
