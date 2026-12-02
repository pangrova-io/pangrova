package org.pangrova.streaming.maintenance;

/** A policy-cycle disposition, distinguishing compaction from other completed operations. */
public enum ScheduledMaintenanceOutcome {
    COMPACTION_COMPLETED,
    OTHER_OPERATION_COMPLETED,
    SKIPPED;

    static ScheduledMaintenanceOutcome forCompaction(CompactionResult result) {
        return result.outcome() == MaintenanceOutcome.COMPLETED ? COMPACTION_COMPLETED : SKIPPED;
    }
}
