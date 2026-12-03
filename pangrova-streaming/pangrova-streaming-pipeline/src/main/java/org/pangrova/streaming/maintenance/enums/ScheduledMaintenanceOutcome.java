package org.pangrova.streaming.maintenance.enums;

/** A policy-cycle disposition, distinguishing compaction from other completed operations. */
public enum ScheduledMaintenanceOutcome {
    COMPACTION_COMPLETED,
    OTHER_OPERATION_COMPLETED,
    SKIPPED;

    /** Maps the independently observed compaction outcome to scheduler completion. */
    public static ScheduledMaintenanceOutcome forCompaction(MaintenanceOutcome outcome) {
        return outcome == MaintenanceOutcome.COMPLETED ? COMPACTION_COMPLETED : SKIPPED;
    }

}
