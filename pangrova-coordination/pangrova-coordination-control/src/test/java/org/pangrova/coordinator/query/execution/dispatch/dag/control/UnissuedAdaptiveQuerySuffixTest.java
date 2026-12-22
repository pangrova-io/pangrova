package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.util.ImmutableBitSet;
import org.junit.jupiter.api.Test;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleAttempt;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.PlanResult;
import org.pangrova.planner.cost.distribution.PangrovaDistribution;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.planner.cost.distribution.PangrovaExchange;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class UnissuedAdaptiveQuerySuffixTest {
    @Test
    void selectsOnlyOneUnissuedSourceFreeHashStageBeforeTheOriginalGather() throws Exception {
        var graph = groupedQuery();
        var producer = graph.transfers().stream().filter(edge -> edge.partitionCount() == 4)
                .findFirst().orElseThrow().upstreamStageId();
        var selected = UnissuedAdaptiveQuerySuffix.select(graph, Set.of(producer));
        assertThat(selected.compute().parallelism()).isEqualTo(4);
        assertThat(selected.output().parallelism()).isEqualTo(1);
        assertThat(selected.originalInputs()).singleElement()
                .satisfies(edge -> assertThat(edge.upstreamStageId()).isEqualTo(producer));
        assertThat(selected.outputEdge().upstreamStageId()).isEqualTo(selected.compute().stageId());
        selected.requireNoOutgoingAllocation(Set.of(new ShuffleAttempt(producer, 3)));
        assertThatThrownBy(() -> selected.requireNoOutgoingAllocation(
                Set.of(new ShuffleAttempt(selected.compute().stageId(), 1))))
                .hasMessageContaining("not replace an original outgoing allocation");

        assertThatThrownBy(() -> UnissuedAdaptiveQuerySuffix.select(graph, Set.of()))
                .hasMessageContaining("exactly one");
        assertThatThrownBy(() -> UnissuedAdaptiveQuerySuffix.select(graph, Set.of(producer, 999)))
                .hasMessageContaining("outside");
        assertThatThrownBy(() -> UnissuedAdaptiveQuerySuffix.select(graph, Set.of(producer,
                selected.compute().stageId()))).hasMessageContaining("exactly one");
        assertThatThrownBy(() -> UnissuedAdaptiveQuerySuffix.select(graph, Set.of(producer,
                selected.output().stageId()))).hasMessageContaining("result was issued");
    }

    static AuthorizedStageGraph groupedQuery() throws Exception {
        return groupedQuery(4);
    }

    static AuthorizedStageGraph groupedQuery(int width) throws Exception {
        var compiler = new SqlCompiler();
        var compiled = compiler.compileForPolicyApplication("SELECT id FROM (VALUES (1), (2)) AS v(id)");
        var values = compiled.plan();
        var hash = PangrovaDistribution.hash(List.of(0));
        var input = new PangrovaExchange(values.getCluster(), values.getTraitSet().replace(hash), values, hash);
        var group = LogicalAggregate.create(input, List.of(), ImmutableBitSet.of(0), null, List.of());
        var purpose = StageTerminalPurpose.QUERY_RESULT;
        var graph = new PlanResult(group, List.of("id")).toPlannedQuery().fragment(width);
        return AuthorizedStageGraph.compile(graph, compiler, List.of("id"), purpose);
    }
}
