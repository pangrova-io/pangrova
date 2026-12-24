package org.pangrova.persistence.workflow.api.maintenance;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.workflow.api.maintenance.enums.PaimonCompactionPreparationPhase;

import java.util.UUID;

/** Paimon's original format-specific recovery decisions, never an independent publication authority. */
@Experimental
public interface PaimonCompactionRecoveryRetirement {
    /** Advisory observation of the retained original admission. */
    boolean ownsOriginal(UUID runId);

    /** Advisory observation of the original preparation; publication rechecks its evidence atomically. */
    PaimonCompactionPreparationPhase observePreparation(UUID runId);

    /** Confirms an abandoned preparation under the exact successor's maintenance lease. */
    boolean confirmAbandonedPreparation(ExecutionAnchor claim, String holder, long epoch);

    /** Confirms original terminal and physical exit under the exact successor anchor. */
    boolean confirm(ExecutionAnchor claim);

    /** Confirms the distinct no-dispatch retirement decision, not inferred publication or drain. */
    boolean confirmUnstarted(ExecutionAnchor claim);
}
