package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;

/** Artifact-owned projection of the recorded Lance source into the common Worker planning SPI. */
@Internal
public interface LanceRecordedCompactionPlanningFormat
        extends RecordedCompactionPlanningFactory<LanceRecordedCompactionPlanningFormat.OriginalAccess> {
    /** The qualified host supplies the admitted Worker plan and independently reopens the original source. */
    interface OriginalAccess {
        LanceOrdinaryPlanResult.Prepared prepare(CompactionPlanningRequest original, Runnable requireOwned);
        LanceCompactionAuthority.StageSource reopen(CompactionPlanningRequest original, Runnable requireOwned);
    }
}
