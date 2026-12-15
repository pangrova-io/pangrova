package org.pangrova.coordinator.query.execution.dispatch.dag.runtime;

import org.pangrova.execution.task.StageDispatchRecord;

import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.execution.stage.QueryExecutionScope;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.coordinator.query.stage.StageNode;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.cost.distribution.PangrovaDistribution;
import org.pangrova.planner.cost.distribution.PangrovaExchange;
import org.pangrova.planner.analysis.PlanResult;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual live DAG serialization, not a Native transport or value oracle. */
class DAGStageExchangeSchemaTest {
    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT x + 1 AS \"total\" FROM (SELECT 2 AS x UNION ALL SELECT 3 AS x) t",
            "SELECT SUM(x) AS \"total\" FROM (SELECT 2 AS x UNION ALL SELECT 3 AS x) t",
            "SELECT a.id, b.id FROM (SELECT 1 AS id) a JOIN (SELECT 1 AS id) b ON a.id = b.id"
    })
    void liveExchangeUsesActualProducerSchemaInsteadOfPresentationNames(String sql) throws Exception {
        var fixture = fixture(sql);
        var prepared = fixture.state().compilePlan(fixture.producer(), fixture.context().preOptColumnNames());
        recordDispatchedProducer(fixture, prepared.plan().toByteArray());
        var source = prepared.plan().getRelations(0).getRoot();
        var expected = SubstraitRelationLayout.describe(source.getInput()).outputSchema();
        var output = fixture.state().compilePlan(
                fixture.consumer(), fixture.context().preOptColumnNames()).plan()
                .getRelations(0).getRoot();
        var input = output.getInput().getExtensionLeaf().getDetail()
                .unpack(RelationDetailEnvelope.class).getExchangeInput();
        assertThat(expected.getNamesList()).isNotEqualTo(source.getNamesList());
        assertThat(input.getOutputSchema()).isEqualTo(expected);
        assertThat(fixture.producer().stagePlan().requireLiveFragment()).isNotNull();
        assertThat(output.getNamesList()).isEqualTo(fixture.consumer().stagePlan().fieldNames());
    }

    @Test
    void refusesToSerializeConsumerBeforeItsProducerIsPrepared() {
        var fixture = fixture("SELECT 2 AS x");
        assertThatThrownBy(() -> fixture.state().compilePlan(
                fixture.consumer(), fixture.context().preOptColumnNames()))
                .hasMessageContaining("no dispatched producer plan");
    }

    @Test
    void usesFinalBoundProducerBytesNotTheOriginalFragment() throws Exception {
        var fixture = fixture("SELECT 2 AS x");
        var bound = boundProducer(fixture, false);
        recordDispatchedProducer(fixture, bound.planBytes());
        var output = fixture.state().compilePlan(
                fixture.consumer(), fixture.context().preOptColumnNames()).plan()
                .getRelations(0).getRoot();
        var input = output.getInput().getExtensionLeaf().getDetail()
                .unpack(RelationDetailEnvelope.class).getExchangeInput();
        assertThat(input.getOutputSchema().getNamesList()).containsExactly("bound_value");
        assertThat(output.getNamesList()).containsExactly("x");
    }

    @Test
    void refusesFinalProducerTypeDriftInsteadOfRenamingItAway() throws Exception {
        var fixture = fixture("SELECT 2 AS x");
        var bound = boundProducer(fixture, true);
        recordDispatchedProducer(fixture, bound.planBytes());
        assertThatThrownBy(() -> fixture.state().compilePlan(
                fixture.consumer(), fixture.context().preOptColumnNames()))
                .hasMessageContaining("input type differs from producer");
    }

    private static void recordDispatchedProducer(Fixture fixture, byte[] plan) {
        var request = org.pangrova.coordinator.CanonicalTaskRequestTestFixture.request(
                "producer-task", "live-wire-query", fixture.producer().stageId(), 0,
                org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ, plan);
        fixture.state().dispatched().add(new StageDispatchRecord(fixture.producer().stageId(), null, 0, 0,
                        request));
    }

    private static SerializedPlanFragment boundProducer(Fixture fixture, boolean changeType) throws Exception {
        var serialized = fixture.state().compilePlan(fixture.producer(), fixture.context().preOptColumnNames());
        var plan = serialized.plan();
        var root = plan.getRelations(0).getRoot();
        var schema = SubstraitRelationLayout.describe(root.getInput()).outputSchema().toBuilder()
                .clearNames().addNames("bound_value");
        if (changeType) {
            schema.setStruct(schema.getStruct().toBuilder().setTypes(0, Type.newBuilder()
                    .setString(Type.String.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED))));
        }
        var input = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addNames("actual_bound_source")));
        var exchange = root.getInput().getExchange().toBuilder().setInput(input);
        return new SerializedPlanFragment(plan.toBuilder().setRelations(0, plan.getRelations(0).toBuilder()
                .setRoot(root.toBuilder().setInput(Rel.newBuilder().setExchange(exchange))))
                .build().toByteArray(), List.of(), List.of());
    }

    private static Fixture fixture(String sql) {
        var compiler = new SqlCompiler();
        var compiled = compiler.compileForPolicyApplication(sql);
        var node = compiled.plan();
        var exchange = new PangrovaExchange(node.getCluster(), node.getTraitSet(), node,
                PangrovaDistribution.SINGLETON, 1);
        var dag = StageDAG.fromFragmentedPlan(
                new PlanResult(exchange, List.of()).toPlannedQuery().fragment(1));
        assertThat(dag.stageEdges()).hasSize(1);
        var edge = dag.stageEdges().get(0);
        var producer = dag.findStageNode(edge.upstreamStageId());
        var consumer = dag.findStageNode(edge.downstreamStageId());
        var session = new QuerySession("live-wire-query", Map.of(),
                new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH), "tenant-a", java.util.Optional.empty(), new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var state = DAGExecutionState.create(new StageExecutionContext.Live(session), dag,
                compiler, null, null, ignored -> { });
        var context = QueryExecutionScope.readOnly(session);
        return new Fixture(state, context, producer, consumer);
    }

    private record Fixture(DAGExecutionState state, QueryExecutionScope context, StageNode producer, StageNode consumer) {}
}
