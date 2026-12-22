package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergCompactionRecoveryRetirement;
import org.pangrova.server.coordinator.bootstrap.enums.CompactionVisit;

/** Routes maintenance claims before the ordinary SQL owner can release an apparently idle execution. */
final class WorkerCompactionRecoveryRuntime implements RecoveredTaskDrainPoll.CompactionRecovery {
    private final HighAvailabilityCoordinationService coordination;
    private final JdbcIcebergCompactionRecoveryRetirement iceberg;
    private final PaimonCompactionRecoveryRuntime paimon;
    private volatile boolean serving;

    WorkerCompactionRecoveryRuntime(HighAvailabilityCoordinationService coordination,
            JdbcIcebergCompactionRecoveryRetirement iceberg, PaimonCompactionRecoveryRuntime paimon) {
        this.coordination = coordination;
        this.iceberg = iceberg;
        this.paimon = paimon;
    }

    void enable() {
        paimon.enable();
        serving = true;
    }

    void seal() {
        serving = false;
        paimon.seal();
    }

    boolean owns(ExecutionAnchor claim) {
        return iceberg.ownsOriginal(claim) || paimon.owns(claim);
    }

    @Override
    public CompactionVisit visit(ExecutionAnchor claim) {
        if (!iceberg.ownsOriginal(claim)) return paimon.visit(claim);
        if (!serving) return CompactionVisit.RETRY;
        // A drain is not authorization to issue a new attempt or publish another owner's staged output.
        if (!iceberg.confirmUnstarted(claim) && !iceberg.confirmTerminal(claim)) {
            if (claim.expiresAt().isAfter(java.time.Instant.now()) && iceberg.awaitsPublication(claim)) {
                return CompactionVisit.RETRY;
            }
            return CompactionVisit.COLLECT_DRAINS;
        }
        if (coordination.releaseDrainedRecoveryClaim(claim, false)
                || coordination.isQueryRetired(claim.executionId())) {
            return CompactionVisit.RETIRED;
        }
        return CompactionVisit.RETRY;
    }

    @Override
    public void defer(ExecutionAnchor claim) {
        coordination.yieldExecution(claim);
    }
}
