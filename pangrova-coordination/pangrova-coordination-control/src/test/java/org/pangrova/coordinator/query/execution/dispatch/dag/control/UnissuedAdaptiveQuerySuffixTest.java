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

    @Test
    void v2TemporalRecoveryPreservesOriginalUnissuedHashBucketsAndRejectsV1OrIssuedCompute() throws Exception {
        var graph = temporalQuery(true, 4);
        var producers = graph.transfers().stream().filter(edge -> edge.shuffleType() == org.pangrova.planner.enums.ShuffleType.HASH)
                .map(org.pangrova.planner.analysis.StageTransfer::upstreamStageId).collect(java.util.stream.Collectors.toSet());
        assertThat(producers).hasSize(2);
        var suffix = UnissuedAdaptiveQuerySuffix.select(graph, producers);
        assertThat(suffix.fixedTemporalInputs()).isTrue();
        assertThat(suffix.originalInputs()).hasSize(2);
        assertThat(suffix.compute().parallelism()).isEqualTo(4);
        assertThatThrownBy(() -> UnissuedAdaptiveQuerySuffix.select(graph, Set.of(producers.iterator().next())))
                .isInstanceOf(IllegalArgumentException.class);
        var digest = "a".repeat(64);
        var inputs = suffix.originalInputs().stream().map(edge -> {
            var parts = new java.util.HashMap<Integer, org.pangrova.shuffle.api.ShuffleCommitReceipt.Partition>();
            for (int i = 0; i < 4; i++) {
                parts.put(i, new org.pangrova.shuffle.api.ShuffleCommitReceipt.Partition(0, 1L + i, 1, digest));
            }
            var publication = new org.pangrova.shuffle.api.ShufflePublication("original-query", edge.upstreamStageId(),
                    1, "allocation-" + edge.upstreamStageId());
            return new AdaptiveQueryRecoveryPreparation.Input(edge,
                    new org.pangrova.shuffle.api.ShuffleCommitReceipt(publication, 1, digest, parts),
                    null, digest, digest);
        }).toList();
        var policy = org.pangrova.planner.adaptivequery.AdaptiveQueryConfig.ENABLED;
        var observed = new AdaptiveQueryRecoveryPreparation.Observed(java.util.UUID.randomUUID(), digest, digest,
                "original-query", "tenant", policy, suffix, inputs);
        var proposed = observed.proposeLayout(policy);
        assertThat(proposed.originalCount()).isEqualTo(4);
        assertThat(proposed.consumers()).hasSize(4);
        for (int partition = 0; partition < 4; partition++) {
            var consumer = proposed.consumers().get(partition);
            assertThat(consumer.partitions().startInclusive()).isEqualTo(partition);
            assertThat(consumer.partitions().endExclusive()).isEqualTo(partition + 1);
            assertThat(consumer.partitions().totalBytes()).isEqualTo(2L * (partition + 1));
            assertThat(consumer.ranges()).isEmpty();
        }
        var decision = AdaptiveComputeLayoutDecision.propose(observed, policy);
        assertThat(decision.inputLayout()).isEqualTo(proposed);
        assertThat(AdaptiveComputeLayoutDecision.decode(decision.encode())).isEqualTo(decision);

        var issued = new java.util.HashSet<>(producers);
        issued.add(suffix.compute().stageId());
        assertThatThrownBy(() -> UnissuedAdaptiveQuerySuffix.select(graph, issued)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> suffix.requireNoOutgoingAllocation(Set.of(new ShuffleAttempt(suffix.compute().stageId(), 1))))
                .hasMessageContaining("not replace an original outgoing allocation");
        var tooWide = temporalQuery(true, 32);
        var wideSources = tooWide.transfers().stream().filter(edge -> edge.shuffleType() == org.pangrova.planner.enums.ShuffleType.HASH)
                        .map(org.pangrova.planner.analysis.StageTransfer::upstreamStageId).collect(java.util.stream.Collectors.toSet());
        assertThatThrownBy(() -> UnissuedAdaptiveQuerySuffix.select(tooWide, wideSources))
                .hasMessageContaining("bounded unsplit bucket roster");
        assertThatThrownBy(() -> UnissuedAdaptiveQuerySuffix.select(temporalQuery(false, 4), Set.copyOf(producers)))
                .hasMessageContaining("Original result");
    }

    @Test
    void timeHaloRecoveryReusesTheOriginalCompleteBucketPublicationsWithoutRescanning() throws Exception {
        var graph = temporalQuery(true, 4, true);
        var producers = graph.transfers().stream()
                .filter(edge -> edge.shuffleType() == org.pangrova.planner.enums.ShuffleType.HASH)
                .map(org.pangrova.planner.analysis.StageTransfer::upstreamStageId)
                .collect(java.util.stream.Collectors.toSet());
        assertThat(producers).hasSize(2);
        var suffix = UnissuedAdaptiveQuerySuffix.select(graph, producers);
        assertThat(suffix.fixedTemporalInputs()).isTrue();
        assertThat(suffix.compute().parallelism()).isEqualTo(4);
        assertThat(suffix.compute().sources()).isEmpty();
        assertThat(suffix.originalInputs()).hasSize(2).allSatisfy(edge -> {
            assertThat(edge.distributionKeys()).hasSize(2);
            assertThat(edge.partitionCount()).isEqualTo(4);
            assertThat(edge.requireComplete()).isTrue();
        });
        var issued = new java.util.HashSet<>(producers);
        issued.add(suffix.compute().stageId());
        assertThatThrownBy(() -> UnissuedAdaptiveQuerySuffix.select(graph, issued))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static AuthorizedStageGraph temporalQuery(boolean v2, int partitions) throws Exception {
        return temporalQuery(v2, partitions, false);
    }

    private static AuthorizedStageGraph temporalQuery(boolean v2, int partitions, boolean halo) throws Exception {
        var schema = org.apache.calcite.jdbc.CalciteSchema.createRootSchema(false);
        schema.add("frames", new org.apache.calcite.schema.impl.AbstractTable() {
            @Override public org.apache.calcite.rel.type.RelDataType getRowType(org.apache.calcite.rel.type.RelDataTypeFactory types) {
                return types.builder().add("episode", org.apache.calcite.sql.type.SqlTypeName.BIGINT)
                        .add("event_ns", org.apache.calcite.sql.type.SqlTypeName.BIGINT).build();
            }
        });
        schema.add("observations", new org.apache.calcite.schema.impl.AbstractTable() {
            @Override public org.apache.calcite.rel.type.RelDataType getRowType(org.apache.calcite.rel.type.RelDataTypeFactory types) {
                return types.builder().add("episode", org.apache.calcite.sql.type.SqlTypeName.BIGINT)
                        .add("event_ns", org.apache.calcite.sql.type.SqlTypeName.BIGINT)
                        .add("seq", org.apache.calcite.sql.type.SqlTypeName.BIGINT)
                        .add("obs_id", org.apache.calcite.sql.type.SqlTypeName.BIGINT).build();
            }
        });
        var planner = new org.pangrova.planner.analysis.PangrovaPlanner(schema);
        var compiler = new SqlCompiler(planner, new org.pangrova.planner.substrait.SubstraitConverter(),
                new org.pangrova.planner.substrait.SubstraitPlanSerializer());
        var planned = planner.plan("SELECT r.event_ns, o.obs_id FROM frames r LEFT ASOF JOIN observations o "
                + "MATCH_CONDITION (r.event_ns >= o.event_ns) ON r.episode = o.episode "
                + "TOLERANCE_NS 5 TIE_BREAK BY (o.seq, o.obs_id)"
                + (v2 ? " RESOURCE_BUDGET (100000, 83886080)" : "")
                + (halo ? " TIME_BUCKET_NS 10" : ""));
        return AuthorizedStageGraph.compile(planned.toPlannedQuery().fragment(partitions),
                compiler, List.of("event_ns", "obs_id"), StageTerminalPurpose.QUERY_RESULT);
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
