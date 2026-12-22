package org.pangrova.materialization.usecase;

import java.time.Instant;
import java.util.Objects;

/**
 * Outcome of one distributed materialization recovery pass.
 *
 * <p>Combines the standard reconciliation counters with cross-node failure
 * detection results.</p>
 *
 * @param reconcileReport standard reconciliation counters
 * @param deadWorkerAttempts BUILDING attempts detected with dead execution anchors
 * @param observedAt instant the pass was executed
 */
public record DistributedRecoveryReport(
        ReconcileReport reconcileReport,
        int deadWorkerAttempts,
        Instant observedAt) {

    public DistributedRecoveryReport {
        Objects.requireNonNull(reconcileReport, "reconcileReport must not be null");
        Objects.requireNonNull(observedAt, "observedAt must not be null");
        if (deadWorkerAttempts < 0) {
            throw new IllegalArgumentException("deadWorkerAttempts must not be negative");
        }
    }

    /** Whether any recovery activity occurred during this pass. */
    public boolean hasActivity() {
        return reconcileReport.examined() > 0 || deadWorkerAttempts > 0;
    }

    /** Total attempts that were successfully recovered (adopted or abandoned). */
    public int totalResolved() {
        return reconcileReport.adopted() + reconcileReport.abandoned()
                + reconcileReport.superseded();
    }

    /** Whether any attempts remain in a non-terminal state after this pass. */
    public boolean hasUnresolved() {
        return reconcileReport.quarantined() > 0 || reconcileReport.failed() > 0;
    }
}
