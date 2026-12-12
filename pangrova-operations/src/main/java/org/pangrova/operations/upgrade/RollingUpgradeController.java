package org.pangrova.operations.upgrade;

import org.pangrova.common.annotation.ExperimentalImplementation;
import org.pangrova.operations.enums.NodeUpgradeOutcome;
import org.pangrova.operations.enums.NodeUpgradePhase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Orchestrates rolling upgrades across cluster nodes.
 * Workers are upgraded first, then coordinators.
 *
 * <p>The host supplies a {@link NodeOperations} backend that completes each
 * infrastructure operation or throws. No infrastructure backend ships with this controller.</p>
 */
@ExperimentalImplementation(trackingIssue = "https://github.com/pangrova/pangrova/issues/F-OPS-002-rolling-upgrade")
public final class RollingUpgradeController {

    private static final Logger LOG = LoggerFactory.getLogger(RollingUpgradeController.class);

    private final VersionCompatibilityChecker compatibilityChecker;
    private final NodeOperations nodeOps;
    private final boolean rollbackOnFailure;
    private final Duration drainTimeout;

    /** Creates a controller with the given backend and failure policy. */
    public RollingUpgradeController(
            VersionCompatibilityChecker compatibilityChecker,
            NodeOperations nodeOps,
            boolean rollbackOnFailure,
            Duration drainTimeout) {
        this.compatibilityChecker = Objects.requireNonNull(compatibilityChecker);
        this.nodeOps = Objects.requireNonNull(nodeOps);
        this.rollbackOnFailure = rollbackOnFailure;
        this.drainTimeout = Objects.requireNonNull(drainTimeout);
    }

    /** Upgrades all workers first, then coordinators, returning per-node results. */
    public UpgradeResult upgradeCluster(
            List<NodeInfo> workers,
            List<NodeInfo> coordinators,
            String targetVersion) {
        List<NodeUpgradeResult> results = new ArrayList<>();
        boolean aborted = upgradeNodes(workers, targetVersion, results);
        if (!aborted) {
            upgradeNodes(coordinators, targetVersion, results);
        }
        return new UpgradeResult(results);
    }

    /**
     * Upgrades nodes sequentially. Stops at the first node whose upgrade did not complete.
     *
     * @return true if upgrade was aborted due to a node failure
     */
    private boolean upgradeNodes(
            List<NodeInfo> nodes,
            String targetVersion,
            List<NodeUpgradeResult> results) {
        for (int i = 0; i < nodes.size(); i++) {
            NodeInfo node = nodes.get(i);
            NodeUpgradeResult result = upgradeNode(node, targetVersion);
            results.add(result);
            if (!result.success()) {
                LOG.warn("event=upgrade_aborted_on_failure nodeId={} remainingNodes={}",
                        node.nodeId(), nodes.size() - i - 1);
                return true;
            }
        }
        return false;
    }

    NodeUpgradeResult upgradeNode(NodeInfo node, String targetVersion) {
        if (!compatibilityChecker.isCompatible(node.currentVersion(), targetVersion)) {
            return new NodeUpgradeResult(node, NodeUpgradeOutcome.FAILED_WITHOUT_ROLLBACK, null,
                    NodeUpgradePhase.COMPATIBILITY,
                    "Incompatible: " + node.currentVersion() + " -> " + targetVersion, null);
        }
        var phase = NodeUpgradePhase.VERIFY_CURRENT;
        String observed = null;
        boolean mayHaveChangedRuntime = false;
        try {
            observed = nodeOps.verify(node);
            requireVersion(observed, node.currentVersion());
            phase = NodeUpgradePhase.DRAIN;
            nodeOps.drain(node, drainTimeout);
            phase = NodeUpgradePhase.WAIT_TASKS;
            nodeOps.waitTasks(node);
            phase = NodeUpgradePhase.STOP;
            mayHaveChangedRuntime = true;
            observed = null;
            nodeOps.stop(node);
            phase = NodeUpgradePhase.DEPLOY;
            nodeOps.deploy(node, targetVersion);
            phase = NodeUpgradePhase.START;
            nodeOps.start(node);
            phase = NodeUpgradePhase.VERIFY_TARGET;
            observed = nodeOps.verify(node);
            requireVersion(observed, targetVersion);
            phase = NodeUpgradePhase.UNDRAIN;
            nodeOps.undrain(node);
            return new NodeUpgradeResult(node, NodeUpgradeOutcome.UPGRADED, observed, null, null, null);
        } catch (RuntimeException failure) {
            String reason = reason(failure);
            LOG.error("event=node_upgrade_failed nodeId={} phase={} error={}", node.nodeId(), phase, reason);
            if (!rollbackOnFailure || !mayHaveChangedRuntime) {
                return new NodeUpgradeResult(node, NodeUpgradeOutcome.FAILED_WITHOUT_ROLLBACK, observed,
                        phase, reason, null);
            }
            return rollback(node, phase, reason);
        }
    }

    private NodeUpgradeResult rollback(NodeInfo node, NodeUpgradePhase phase, String reason) {
        String restored = null;
        try {
            nodeOps.rollback(node);
            restored = nodeOps.verify(node);
            requireVersion(restored, node.currentVersion());
            nodeOps.undrain(node);
            return new NodeUpgradeResult(node, NodeUpgradeOutcome.ROLLED_BACK, restored, phase, reason, null);
        } catch (RuntimeException failure) {
            String recoveryReason = reason(failure);
            LOG.error("event=node_rollback_failed nodeId={} error={}", node.nodeId(), recoveryReason);
            return new NodeUpgradeResult(node, NodeUpgradeOutcome.ROLLBACK_FAILED, restored, phase,
                    reason, recoveryReason);
        }
    }

    private static void requireVersion(String observed, String expected) {
        if (!expected.equals(observed)) {
            throw new IllegalStateException("Expected node version " + expected + ", observed " + observed);
        }
    }

    private static String reason(RuntimeException failure) {
        return Objects.toString(failure.getMessage(), failure.getClass().getSimpleName());
    }
}
