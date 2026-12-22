package org.pangrova.coordinator.query.execution.dispatch.dag.control;

import org.junit.jupiter.api.Test;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.session.JournalSessionPayload;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.PlanResult;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.analysis.StageTransfer;
import org.pangrova.planner.cost.distribution.PangrovaDistribution;
import org.pangrova.planner.cost.distribution.PangrovaExchange;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.shuffle.api.ShuffleCommitReceipt;
import org.pangrova.shuffle.api.ShufflePublication;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class UnissuedQueryResultFrontierTest {
    private static final String QUERY = "original-select";
    private static final String PRODUCERS = "a".repeat(64);

    @Test
    void selectsOnlyTheUntouchedTerminalWithTheOriginalFinalizedInput() throws Exception {
        var graph = frozenResult();
        var edge = graph.transfers().get(0);
        var publication = new ShufflePublication(QUERY, edge.upstreamStageId(), 1, "registered-allocation");
        var allocation = new UnissuedQueryResultFrontier.RegisteredInput(publication, 1, PRODUCERS);
        var receipt = receipt(publication, PRODUCERS);
        var frontier = UnissuedQueryResultFrontier.require(admission(), graph, Set.of(edge.upstreamStageId()),
                Map.of(edge.exchangeId(), allocation), Map.of(edge.exchangeId(), receipt));
        assertThat(frontier.terminal().stageId()).isEqualTo(edge.downstreamStageId());
        assertThat(frontier.inputs()).containsExactly(new UnissuedQueryResultFrontier.OriginalInput(edge, receipt));
    }

    @Test
    void neverReplacesAnIssuedTerminalOrSubstitutesAProducerGeneration() throws Exception {
        var graph = frozenResult();
        var edge = graph.transfers().get(0);
        var publication = new ShufflePublication(QUERY, edge.upstreamStageId(), 1, "registered-allocation");
        var allocation = new UnissuedQueryResultFrontier.RegisteredInput(publication, 1, PRODUCERS);
        var allocations = Map.of(edge.exchangeId(), allocation);
        var original = receipt(publication, PRODUCERS);
        assertThatThrownBy(() -> UnissuedQueryResultFrontier.require(admission(), graph,
                Set.of(edge.upstreamStageId(), edge.downstreamStageId()),
                allocations, Map.of(edge.exchangeId(), original))).hasMessageContaining("was issued");
        var other = new ShufflePublication(QUERY, edge.upstreamStageId(), 2, "replacement-allocation");
        for (var mismatched : List.of(receipt(other, PRODUCERS), receipt(publication, "b".repeat(64)))) {
            assertThatThrownBy(() -> UnissuedQueryResultFrontier.require(admission(), graph, Set.of(edge.upstreamStageId()),
                    allocations, Map.of(edge.exchangeId(), mismatched)))
                    .hasMessageContaining("original finalized producer");
        }
    }

    @Test
    void aDifferentQueryCannotReuseAnOtherwiseMatchingRegistrationAndReceipt() throws Exception {
        var graph = frozenResult();
        var edge = graph.transfers().get(0);
        var publication = new ShufflePublication("other-select", edge.upstreamStageId(), 1, "registered-allocation");
        var allocation = new UnissuedQueryResultFrontier.RegisteredInput(publication, 1, PRODUCERS);
        var registered = Map.of(edge.exchangeId(), allocation);
        var observed = Map.of(edge.exchangeId(), receipt(publication, PRODUCERS));
        assertThatThrownBy(() -> UnissuedQueryResultFrontier.require(admission(), graph, Set.of(edge.upstreamStageId()),
                registered, observed)).hasMessageContaining("original finalized producer");
    }

    @Test
    void canonicalGraphRejectsChangedExchangeBeforeCheckingReceipts() throws Exception {
        var original = frozenResult();
        var edge = original.transfers().get(0);
        var otherEdge = new StageTransfer(edge.upstreamStageId(), edge.downstreamStageId(), edge.shuffleType(),
                edge.distributionKeys(), "other-exchange", edge.partitionCount(), edge.batchSerde(), true);
        assertThatThrownBy(() -> new AuthorizedStageGraph(StageTerminalPurpose.QUERY_RESULT,
                original.stages(), List.of(otherEdge)))
                .hasMessageContaining("frozen graph edges");
    }

    static LiveQueryRecoveryAdmission admission() {
        var request = new QueryAcceptanceRequest("reader", "e".repeat(64), "f".repeat(64));
        var session = new JournalSessionPayload(QUERY, "workspace", "reader");
        var fact = new QueryStateEvent(JournalEventContext.create(1, "original-owner"), QUERY, "SELECT 1",
                CanonicalJsonMapper.writeValueAsStringUnchecked(session), "QUEUED", null,
                QueryAcceptance.pending(request, QUERY, QueryAcceptance.DEFAULT_RETENTION_MS));
        return LiveQueryRecoveryAdmission.require("workspace", request, fact);
    }

    static AuthorizedStageGraph frozenResult() throws Exception {
        var compiler = new SqlCompiler();
        var compiled = compiler.compileForPolicyApplication("SELECT COUNT(*) AS total FROM (VALUES (1)) AS v(id)");
        var node = compiled.plan();
        var cut = new PangrovaExchange(node.getCluster(), node.getTraitSet(), node, PangrovaDistribution.SINGLETON, 1);
        var purpose = StageTerminalPurpose.QUERY_RESULT;
        var graph = new PlanResult(cut, compiled.preOptimizationColumnNames()).toPlannedQuery().fragment(1);
        return AuthorizedStageGraph.compile(graph, compiler, compiled.preOptimizationColumnNames(), purpose);
    }

    private static ShuffleCommitReceipt receipt(ShufflePublication publication, String digest) {
        return new ShuffleCommitReceipt(publication, 1, digest,
                Map.of(0, new ShuffleCommitReceipt.Partition(0, 16, 1, "c".repeat(64))));
    }
}
