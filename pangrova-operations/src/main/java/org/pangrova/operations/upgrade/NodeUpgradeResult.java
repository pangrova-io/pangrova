package org.pangrova.operations.upgrade;

import org.pangrova.operations.enums.NodeUpgradeOutcome;
import org.pangrova.operations.enums.NodeUpgradePhase;

import java.util.Objects;

/** Per-node forward and recovery outcomes observed during this invocation. */
public record NodeUpgradeResult(NodeInfo node, NodeUpgradeOutcome outcome, String observedVersion,
        NodeUpgradePhase failedPhase, String failureReason, String rollbackFailure) {
    public NodeUpgradeResult {
        Objects.requireNonNull(node, "node");
        Objects.requireNonNull(outcome, "outcome");
        boolean succeeded = outcome == NodeUpgradeOutcome.UPGRADED;
        if (succeeded != (failedPhase == null) || succeeded != (failureReason == null)
                || (outcome == NodeUpgradeOutcome.ROLLBACK_FAILED) != (rollbackFailure != null)
                || ((succeeded || outcome == NodeUpgradeOutcome.ROLLED_BACK)
                        && (observedVersion == null || observedVersion.isBlank()))) {
            throw new IllegalArgumentException("Inconsistent node upgrade outcome");
        }
    }

    public boolean success() {
        return outcome == NodeUpgradeOutcome.UPGRADED;
    }
}
