package org.pangrova.operations.upgrade;

import org.pangrova.common.enums.ClusterNodeType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.operations.enums.NodeUpgradeOutcome;
import org.pangrova.operations.enums.NodeUpgradePhase;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class RollingUpgradeControllerTest {
    private final List<String> calls = new ArrayList<>();
    private final NodeInfo worker = new NodeInfo("worker", ClusterNodeType.WORKER, "1.0");
    private final NodeInfo coordinator = new NodeInfo("coordinator", ClusterNodeType.COORDINATOR, "1.0");
    private final Map<String, String> versions = new java.util.HashMap<>();
    private NodeUpgradePhase failedPhase;
    private boolean rollbackFails;
    private boolean rollbackRestores = true;

    @Test
    void verifiesWorkersBeforeUpgradingTheCoordinator() {
        var result = controller(true).upgradeCluster(List.of(worker), List.of(coordinator), "1.1");
        assertThat(result.nodeResults()).hasSize(2).allMatch(NodeUpgradeResult::success);
        assertThat(calls).containsExactly("verify worker", "drain worker", "wait worker", "stop worker", "deploy 1.1 worker",
                "start worker", "verify worker", "undrain worker", "verify coordinator", "drain coordinator", "wait coordinator",
                "stop coordinator", "deploy 1.1 coordinator", "start coordinator", "verify coordinator",
                "undrain coordinator");
    }

    @ParameterizedTest
    @EnumSource(value = NodeUpgradePhase.class, names = "COMPATIBILITY", mode = EnumSource.Mode.EXCLUDE)
    void interruptedPhaseReturnsItsRecoveryOutcomeAndStopsTheRollout(NodeUpgradePhase phase) {
        failedPhase = phase;
        var result = controller(true).upgradeCluster(List.of(worker), List.of(coordinator), "1.1");
        assertThat(result.nodeResults()).singleElement().satisfies(node -> {
            assertThat(node.failedPhase()).isEqualTo(phase);
            assertThat(node.failureReason()).contains(phase.name());
            if (phase == NodeUpgradePhase.VERIFY_CURRENT || phase == NodeUpgradePhase.DRAIN
                    || phase == NodeUpgradePhase.WAIT_TASKS) {
                assertThat(node.outcome()).isEqualTo(NodeUpgradeOutcome.FAILED_WITHOUT_ROLLBACK);
                assertThat(calls).doesNotContain("rollback worker");
            } else {
                assertThat(node.outcome()).isEqualTo(NodeUpgradeOutcome.ROLLED_BACK);
                assertThat(node.observedVersion()).isEqualTo("1.0");
                assertThat(calls).endsWith("rollback worker", "verify worker", "undrain worker");
            }
        });
    }

    @Test
    void failedRollbackReportsBothErrorsAndDoesNotRestoreTraffic() {
        failedPhase = NodeUpgradePhase.START;
        rollbackFails = true;
        var step = controller(true).upgradeCluster(List.of(worker), List.of(coordinator), "1.1").nodeResults().get(0);
        assertThat(step.outcome()).isEqualTo(NodeUpgradeOutcome.ROLLBACK_FAILED);
        assertThat(step.failureReason()).contains("START");
        assertThat(step.rollbackFailure()).contains("restore failed");
        assertThat(step.observedVersion()).isNull();
        assertThat(calls).doesNotContain("undrain worker");
    }

    @Test
    void mismatchedRollbackVersionRemainsDrained() {
        failedPhase = NodeUpgradePhase.VERIFY_TARGET;
        rollbackRestores = false;
        var step = controller(true).upgradeCluster(List.of(worker), List.of(coordinator), "1.1").nodeResults().get(0);
        assertThat(step.outcome()).isEqualTo(NodeUpgradeOutcome.ROLLBACK_FAILED);
        assertThat(step.observedVersion()).isEqualTo("1.1");
        assertThat(step.rollbackFailure()).contains("Expected node version 1.0");
        assertThat(calls).doesNotContain("undrain worker");
    }

    @Test
    void disabledRollbackStillStopsBeforeAnotherNode() {
        failedPhase = NodeUpgradePhase.START;
        var result = controller(false).upgradeCluster(List.of(worker), List.of(coordinator), "1.1");
        assertThat(result.nodeResults()).singleElement().extracting(NodeUpgradeResult::outcome)
                .isEqualTo(NodeUpgradeOutcome.FAILED_WITHOUT_ROLLBACK);
        assertThat(calls).doesNotContain("rollback worker", "drain coordinator");
    }

    @Test
    void alreadyChangedVersionStopsBeforeDrainOnRestart() {
        versions.put(worker.nodeId(), "1.1");
        var step = controller(true).upgradeCluster(List.of(worker), List.of(coordinator), "1.1").nodeResults().get(0);
        assertThat(step.failedPhase()).isEqualTo(NodeUpgradePhase.VERIFY_CURRENT);
        assertThat(step.observedVersion()).isEqualTo("1.1");
        assertThat(calls).containsExactly("verify worker");
    }

    private void enter(String call, NodeInfo node, NodeUpgradePhase phase) {
        calls.add(call + " " + node.nodeId());
        if (phase == failedPhase) {
            failedPhase = null;
            throw new IllegalStateException("interrupted " + phase.name());
        }
    }

    private RollingUpgradeController controller(boolean rollback) {
        return new RollingUpgradeController(new VersionCompatibilityChecker(Map.of("1.0", 1, "1.1", 2)),
                new NodeOperations() {
                    public void drain(NodeInfo node, Duration timeout) { enter("drain", node, NodeUpgradePhase.DRAIN); }
                    public void waitTasks(NodeInfo node) { enter("wait", node, NodeUpgradePhase.WAIT_TASKS); }
                    public void stop(NodeInfo node) { enter("stop", node, NodeUpgradePhase.STOP); }
                    public void deploy(NodeInfo node, String version) {
                        enter("deploy " + version, node, NodeUpgradePhase.DEPLOY);
                        versions.put(node.nodeId(), version);
                    }
                    public void start(NodeInfo node) { enter("start", node, NodeUpgradePhase.START); }
                    public String verify(NodeInfo node) {
                        String version = versions.getOrDefault(node.nodeId(), node.currentVersion());
                        enter("verify", node, version.equals(node.currentVersion())
                                ? NodeUpgradePhase.VERIFY_CURRENT : NodeUpgradePhase.VERIFY_TARGET);
                        return version;
                    }
                    public void undrain(NodeInfo node) { enter("undrain", node, NodeUpgradePhase.UNDRAIN); }
                    public void rollback(NodeInfo node) {
                        calls.add("rollback " + node.nodeId());
                        if (rollbackFails) throw new IllegalStateException("restore failed");
                        if (rollbackRestores) versions.put(node.nodeId(), node.currentVersion());
                    }
                }, rollback, Duration.ofSeconds(5));
    }
}
