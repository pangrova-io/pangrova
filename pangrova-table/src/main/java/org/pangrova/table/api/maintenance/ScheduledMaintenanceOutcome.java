package org.pangrova.table.api.maintenance;

import org.pangrova.common.api.annotation.Internal;

/** A policy-cycle disposition, distinguishing compaction from other completed operations. */
public enum ScheduledMaintenanceOutcome {
    COMPACTION_COMPLETED,
    OTHER_OPERATION_COMPLETED,
    SKIPPED;

    /** Maps the compaction receipt to its existing scheduled-cycle disposition. */
    @Internal
    public static ScheduledMaintenanceOutcome forCompaction(CompactionResult result) {
        return result.outcome() == MaintenanceOutcome.COMPLETED ? COMPACTION_COMPLETED : SKIPPED;
    }
}
