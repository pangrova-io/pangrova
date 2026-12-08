package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.v2.TaskRequest;

/**
 * Host-only extension of the shared compaction contract. It owns the canonical
 * task-to-catalog projection; format plugins only consume the existing WorkerAccess
 * and maintenance DTOs. No host persistence or generated transport type enters a connector implementation.
 */
@Internal
public interface PaimonHostCompactionAuthority extends PaimonCompactionAuthority {
    /** Reopen the exact independently issued Worker task using its original recorded maintenance admission. */
    @Override
    default StageReservations openIssuedStage(TaskRequest request) {
        var original = PaimonCompactionStageRequest.admitted(request);
        var recorded = reopenRecorded(original.key(), original.principal(), original.attempt().plan().run());
        return openStage(recorded, original);
    }

    /** Host transaction receives only the typed catalog projection, not a generated task envelope. */
    StageReservations openStage(Recorded recorded, PaimonCompactionStageRequest request);
}
