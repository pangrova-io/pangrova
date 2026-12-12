package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.Optional;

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

    /** Backend-issued successor execution and maintenance grants; neither is a physical write grant. */
    record PublicationRecoveryGrant(ExecutionAnchor execution, String maintenanceHolder, long maintenanceEpoch) {
        public PublicationRecoveryGrant {
            Objects.requireNonNull(execution);
            if (maintenanceHolder == null || maintenanceHolder.isBlank() || maintenanceEpoch <= 0) {
                throw new IllegalArgumentException("Paimon publication recovery requires an exact successor lease");
            }
        }
    }

    /**
     * Enter an untouched original metadata preparation once after the original
     * physical stages and coordinator are drained. No Worker may be reissued
     * and the exact retained source/budget is not rebased.
     */
    default Optional<PaimonRetainedPublication> recoverUnstartedPublication(SourceTableKey key, String principal,
            ConnectorMaintenanceRun original, PublicationRecoveryGrant grant, CompactionPlan.Budget budget,
            PaimonCatalogFormat format, Supplier<Map<String, String>> resolvedCatalog, Runnable checkpoint) {
        throw new UnsupportedOperationException("Paimon untouched preparation recovery is unavailable");
    }

    /**
     * Finish only an already sealed original SDK proposal under the exact newer recovery grants.
     * An incomplete preparation is not eligible; this path may never plan, dispatch, reserve,
     * write new objects, or rebase the original source. The backend must prove every original drain.
     */
    default Optional<PaimonRetainedPublication> recoverPreparedPublication(SourceTableKey key, String principal,
            ConnectorMaintenanceRun original, PublicationRecoveryGrant grant, PaimonCatalogFormat format) {
        throw new UnsupportedOperationException("Paimon prepared publication recovery is unavailable");
    }
}
