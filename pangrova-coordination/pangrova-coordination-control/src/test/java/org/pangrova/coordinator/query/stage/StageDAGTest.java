package org.pangrova.coordinator.query.stage;

import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.junit.jupiter.api.Test;
import org.pangrova.planner.enums.ShuffleType;
import org.pangrova.query.api.enums.StageState;
import org.pangrova.query.api.error.QueryFailure;

import java.util.List;
import java.util.Map;
import java.util.Set;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for StageNode and StageDAG.
 */
class StageDAGTest {

    private static final RelDataTypeFactory TYPE_FACTORY = new JavaTypeFactoryImpl();
    private static final RelOptCluster CLUSTER = RelOptCluster.create(
            new VolcanoPlanner(), new RexBuilder(TYPE_FACTORY));

    private org.pangrova.planner.analysis.PlanFragment dummyPlan() {
        return new org.pangrova.planner.analysis.PlanFragment(LogicalValues.createOneRow(CLUSTER), -1L, -1L);
    }

    @Test
    void stageNodeRejectsNullPlanFragment() {
        // StageNode.checkNotNull(planFragment) must reject a null fragment reference
        // — distinct from a non-null fragment whose inner RelNode is null.
        assertThatThrownBy(() -> new StageNode(0, null, 1, "COMPUTE", List.of()))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("stagePlan");
    }

    @Test
    void stageNodeRejectsZeroParallelism() {
        assertThatThrownBy(() -> new StageNode(0, dummyPlan(), 0, "COMPUTE", List.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("parallelism");
    }

    @Test
    void stageNodeDefaultsNullExchangeSourcesToEmpty() {
        StageNode node = new StageNode(1, dummyPlan(), 2, "OUTPUT", null);
        assertThat(node.exchangeSources()).isEmpty();
    }

    @Test
    void leafStagesReturnsNodesWithoutUpstreamDeps() {
        StageNode leaf = new StageNode(0, dummyPlan(), 1, "COMPUTE", List.of());
        StageNode downstream = new StageNode(1, dummyPlan(), 2, "OUTPUT", List.of());
        // stage 1 depends on stage 0
        StageDAG dag = StageDAG.fromNodes(List.of(leaf, downstream), Map.of(1, List.of(0)), List.of());

        List<StageNode> leaves = dag.leafStages();
        assertThat(leaves).hasSize(1);
        assertThat(leaves.get(0).stageId()).isEqualTo(0);
    }

    @Test
    void readyStagesReturnsStagesWhoseAllDepsCompleted() {
        StageNode s0 = new StageNode(0, dummyPlan(), 1, "COMPUTE", List.of());
        StageNode s1 = new StageNode(1, dummyPlan(), 1, "COMPUTE", List.of());
        StageNode s2 = new StageNode(2, dummyPlan(), 1, "OUTPUT", List.of());
        // s2 depends on both s0 and s1
        StageDAG dag = StageDAG.fromNodes(
                List.of(s0, s1, s2),
                Map.of(2, List.of(0, 1)),
                List.of()
        );

        // only s0 completed — s2 not ready yet
        assertThat(dag.readyStages(Set.of(0)))
                .extracting(StageNode::stageId)
                .containsExactly(1);

        // both s0 and s1 completed — s2 now ready
        assertThat(dag.readyStages(Set.of(0, 1)))
                .extracting(StageNode::stageId)
                .containsExactly(2);
    }

    @Test
    void readyStagesExcludesAlreadyCompleted() {
        StageNode s0 = new StageNode(0, dummyPlan(), 1, "COMPUTE", List.of());
        StageNode s1 = new StageNode(1, dummyPlan(), 1, "OUTPUT", List.of());
        StageDAG dag = StageDAG.fromNodes(List.of(s0, s1), Map.of(1, List.of(0)), List.of());

        // both completed — nothing ready
        assertThat(dag.readyStages(Set.of(0, 1))).isEmpty();
    }

    @Test
    void incompletePairedAdmissionLeavesTheReadyProducerEligibleForRetry() {
        var dag = pairedDag();
        Stage left = dag.findStage(0);
        startProducer(left, "left-original");

        assertThat(dag.admitInputs(2)).isFalse();
        var failure = upstreamConnectionLoss();
        left.onTaskFailed("left-original", failure);
        assertThat(left.tryRestartFailedGeneration(0, 2, failure.errorCode())).isTrue();
        assertThat(left.stateMachine().getState()).isEqualTo(StageState.PLANNED);
    }

    @Test
    void successfulPairedAdmissionPinsBothProducerGenerations() {
        var dag = pairedDag();
        Stage left = dag.findStage(0);
        Stage right = dag.findStage(1);
        startProducer(left, "left-original");
        startProducer(right, "right-original");

        assertThat(dag.admitInputs(2)).isTrue();
        var failure = upstreamConnectionLoss();
        left.onTaskFailed("left-original", failure);
        right.onTaskFailed("right-original", failure);
        assertThat(left.tryRestartFailedGeneration(0, 2, failure.errorCode())).isFalse();
        assertThat(right.tryRestartFailedGeneration(0, 2, failure.errorCode())).isFalse();
    }

    @Test
    void incompleteFanInDoesNotPinAnyProducer() {
        var dag = threeInputDag();
        Stage first = dag.findStage(0);
        Stage last = dag.findStage(2);
        startProducer(first, "first-original");
        startProducer(last, "last-original");

        assertThat(dag.admitInputs(3)).isFalse();
        var failure = upstreamConnectionLoss();
        first.onTaskFailed("first-original", failure);
        last.onTaskFailed("last-original", failure);
        assertThat(first.tryRestartFailedGeneration(0, 2, failure.errorCode())).isTrue();
        assertThat(last.tryRestartFailedGeneration(0, 2, failure.errorCode())).isTrue();
    }

    @Test
    void successfulFanInPinsEveryProducerEvenWithRepeatedDependencies() {
        var dag = threeInputDag();
        var failure = upstreamConnectionLoss();
        for (int producer = 0; producer < 3; producer++) {
            startProducer(dag.findStage(producer), "original-" + producer);
        }

        assertThat(dag.admitInputs(3)).isTrue();
        for (int producer = 0; producer < 3; producer++) {
            Stage stage = dag.findStage(producer);
            stage.onTaskFailed("original-" + producer, failure);
            assertThat(stage.tryRestartFailedGeneration(0, 2, failure.errorCode())).isFalse();
        }
    }

    @Test
    void fanInAdmissionAndProducerRestartCannotBothWin() throws Exception {
        var dag = threeInputDag();
        for (int producer = 0; producer < 3; producer++) {
            startProducer(dag.findStage(producer), "original-" + producer);
        }
        var start = new CyclicBarrier(2);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var admission = executor.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return dag.admitInputs(3);
            });
            var restart = executor.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                var first = dag.findStage(0);
                var failure = upstreamConnectionLoss();
                first.onTaskFailed("original-0", failure);
                return first.tryRestartFailedGeneration(0, 2, failure.errorCode());
            });
            assertThat(admission.get(5, TimeUnit.SECONDS))
                    .isNotEqualTo(restart.get(5, TimeUnit.SECONDS));
        } finally {
            executor.shutdownNow();
        }
    }

    private StageDAG threeInputDag() {
        var nodes = List.of(new StageNode(0, dummyPlan(), 1, "COMPUTE", List.of()),
                new StageNode(1, dummyPlan(), 1, "COMPUTE", List.of()),
                new StageNode(2, dummyPlan(), 1, "COMPUTE", List.of()),
                new StageNode(3, dummyPlan(), 1, "OUTPUT", List.of()));
        return StageDAG.fromNodes(nodes, Map.of(3, List.of(2, 0, 1, 2)), List.of()).withStages("fan-in-query");
    }

    private StageDAG pairedDag() {
        var nodes = List.of(new StageNode(0, dummyPlan(), 1, "COMPUTE", List.of()),
                new StageNode(1, dummyPlan(), 1, "COMPUTE", List.of()),
                new StageNode(2, dummyPlan(), 1, "OUTPUT", List.of()));
        return StageDAG.fromNodes(nodes, Map.of(2, List.of(0, 1)), List.of()).withStages("paired-query");
    }

    private static void startProducer(Stage producer, String task) {
        producer.addTaskId(task);
        producer.stateMachine().transitionTo(StageState.SCHEDULING);
        producer.stateMachine().transitionTo(StageState.RUNNING);
    }

    private static QueryFailure upstreamConnectionLoss() {
        return new QueryFailure("EXCHANGE_CONNECTION_FAILED", "Exchange failure", "Producer connection lost");
    }

    @Test
    void indexesExactEdgesInGraphOrder() {
        var toThree = new StageEdge(0, 3, ShuffleType.SINGLETON, List.of());
        var fromOne = new StageEdge(1, 2, ShuffleType.SINGLETON, List.of());
        var fromZero = new StageEdge(0, 2, ShuffleType.SINGLETON, List.of());
        var nodes = List.of(new StageNode(0, dummyPlan(), 1, "COMPUTE", List.of()),
                new StageNode(1, dummyPlan(), 1, "COMPUTE", List.of()),
                new StageNode(2, dummyPlan(), 1, "OUTPUT", List.of()),
                new StageNode(3, dummyPlan(), 1, "OUTPUT", List.of()));
        var dag = StageDAG.fromNodes(nodes, Map.of(2, List.of(0, 1), 3, List.of(0)),
                List.of(toThree, fromOne, fromZero)).withStages("query");

        assertThat(dag.incomingEdges(2)).containsExactly(fromOne, fromZero);
        assertThat(dag.outgoingEdges(0)).containsExactly(toThree, fromZero);
        assertThat(dag.findDownstreamEdge(0)).isSameAs(toThree);
        assertThat(dag.getEdgeReadMode(1, 2)).isEqualTo(fromOne.readMode());
        assertThat(dag.findDownstreamEdge(3)).isNull();
    }

    @Test
    void emptyDagHasNoLeaves() {
        StageDAG dag = StageDAG.fromNodes(List.of(), Map.of(), List.of());
        assertThat(dag.leafStages()).isEmpty();
        assertThat(dag.readyStages(Set.of())).isEmpty();
    }

    @Test
    void singleStageIsLeafAndReady() {
        StageNode only = new StageNode(0, dummyPlan(), 4, "COMPUTE", List.of());
        StageDAG dag = StageDAG.fromNodes(List.of(only), Map.of(), List.of());

        assertThat(dag.leafStages()).hasSize(1);
        assertThat(dag.readyStages(Set.of())).hasSize(1);
    }
}
