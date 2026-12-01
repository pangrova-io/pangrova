package org.pangrova.coordinator.query.execution.dispatch.dag.runtime;

import io.substrait.proto.Plan;
import io.substrait.proto.Expression;
import io.substrait.proto.Rel;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.ResolvedRetrievalGeneration;
import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.RetrievalPlanBinder;
import org.pangrova.coordinator.query.execution.retrieval.RetrievalIntentCollector;
import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.coordinator.query.stage.StageNode;
import org.pangrova.execution.api.enums.RetrievalMergeStrategy;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.execution.stage.QueryExecutionScope;
import org.pangrova.execution.stage.binding.RetrievalGenerationIntent;
import org.pangrova.execution.stage.binding.RetrievalMergeIntent;
import org.pangrova.execution.stage.enums.RetrievalSourceKind;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.planner.analysis.CompiledStagePlan;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.rerank.FullTextScoringNode;
import org.pangrova.planner.rerank.RerankerPlanNode;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.retrieval.FullTextRetrievalMarkers;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ScoreDirection;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.types.enums.PangrovaType;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual Calcite fragmentation and live producer/binder contracts, not a Native worker value oracle. */
class LiveFullTextProducerIntegrationTest {
    private static final String TABLE = "catalog.schema.docs";
    private static final String HYBRID_SQL = """
            SELECT id, L2_DISTANCE(embedding, ARRAY[1.25, 2.5]) AS distance
            FROM catalog.schema.docs
            WHERE MATCH(content, 'distributed')
            ORDER BY L2_DISTANCE(embedding, ARRAY[1.25, 2.5]) ASC LIMIT 5
            """;
    private static final String TEXT_SQL = """
            SELECT id, BM25_SCORE(content, 'distributed') AS score FROM catalog.schema.docs
            WHERE MATCH(content, 'distributed')
            ORDER BY BM25_SCORE(content, 'distributed') DESC LIMIT 5
            """;

    @Test
    void actualHybridProducerCompilesOnlyWithExactIntentAndCannotShipUnresolvedMarkers() throws Exception {
        var fixture = fixture(HYBRID_SQL, true);
        var intent = intent("11", "content", "distributed");
        var context = fixture.context(intent, Map.of());
        assertThatThrownBy(() -> fixture.state().compilePlan(fixture.producer(), List.of()))
                .hasMessageContaining("unsupported operators");
        var compiled = fixture.state().compilePlan(fixture.producer(), List.of(), context);
        assertThat(compiled.requiresFullTextResolution()).isTrue();
        assertThat(compiled.withPlan(compiled.plan()).requiresFullTextResolution()).isTrue();
        assertThatThrownBy(compiled::serialize).hasMessageContaining("Unbound full-text producer");
        assertThatThrownBy(() -> compiled.requireResolvedFullText(
                new BoundExecutionPlan(compiled.plan().toByteArray(), List.of())))
                .hasMessageContaining("Unresolved full-text retrieval marker");
        assertThatThrownBy(() -> bind(fixture, compiled, context, Map.of()))
                .hasMessageContaining("BM25 retrieval has no immutable artifact binding");

        var bound = bind(fixture, compiled, context, resolved(intent));
        compiled.requireResolvedFullText(bound);
        FullTextRetrievalMarkers.requireResolved(bound.planBytes());
        assertThat(bound.operatorBindings()).anySatisfy(operator ->
                assertThat(operator.getCapability()).isEqualTo(BuiltInCapabilityCatalog.bm25RetrievalPlanRef()));
        var exchange = Plan.parseFrom(bound.planBytes()).getRelations(0).getRoot().getInput().getExchange();
        assertThat(exchange.getInput().getSet().getInputsCount()).isEqualTo(2);
        assertThatThrownBy(() -> compiled.requireResolvedFullText(new BoundExecutionPlan(bound.planBytes(), List.of())))
                .hasMessageContaining("no bound Native BM25 artifact");
    }

    @Test
    void actualSingleTextProducerUsesTheSameMandatoryBindingContract() {
        var fixture = fixture(TEXT_SQL, false);
        var intent = intent("11", "content", "distributed");
        var context = fixture.context(intent, Map.of());
        var compiled = fixture.state().compilePlan(fixture.producer(), List.of(), context);
        assertThat(compiled.requiresFullTextResolution()).isTrue();
        var bound = bind(fixture, compiled, context, resolved(intent));
        compiled.requireResolvedFullText(bound);
        assertThat(bound.operatorBindings()).singleElement().satisfies(operator ->
                assertThat(operator.getCapability()).isEqualTo(BuiltInCapabilityCatalog.bm25RetrievalPlanRef()));
    }

    @Test
    void staleSelectedSourceOrWrongLiteralNeverReceivesMarkerDeferral() {
        var fixture = fixture(HYBRID_SQL, true);
        for (var context : List.of(fixture.context(intent("12", "content", "distributed"), Map.of()),
                fixture.context(intent("11", "content", "distributed"), Map.of(TABLE, 12L)))) {
            assertThatThrownBy(() -> fixture.state().compilePlan(fixture.producer(), List.of(), context))
                    .hasMessageContaining("unsupported operators");
        }
        for (var intent : List.of(intent("11", "other", "distributed"), intent("11", "content", "other"))) {
            assertThatThrownBy(() -> fixture.state().compilePlan(
                    fixture.producer(), List.of(), fixture.context(intent, Map.of())))
                    .hasMessageContaining("exact source column or literal query");
        }
    }

    @Test
    void disjunctionNegationAndCompetingTextQueriesRemainOutsideTheCurrentContract() {
        for (String condition : List.of("MATCH(content, 'distributed') OR id > 0",
                "NOT MATCH(content, 'distributed')",
                "MATCH(content, 'distributed') AND MATCH(content, 'other')")) {
            var fixture = fixture(HYBRID_SQL.replace("WHERE MATCH(content, 'distributed')", "WHERE " + condition), true);
            assertThatThrownBy(() -> fixture.state().compilePlan(fixture.producer(), List.of(),
                    fixture.context(intent("11", "content", "distributed"), Map.of())))
                    .isInstanceOf(org.pangrova.planner.api.exception.PlannerException.class);
        }
    }

    @Test
    void residualScalarPredicateDoesNotEnableUnqualifiedPostTruncationFiltering() {
        var fixture = fixture(HYBRID_SQL.replace("WHERE MATCH(content, 'distributed')",
                "WHERE MATCH(content, 'distributed') AND id > 0"), true);
        assertThatThrownBy(() -> fixture.state().compilePlan(fixture.producer(), List.of(),
                fixture.context(intent("11", "content", "distributed"), Map.of())))
                .hasMessageContaining("filtering before bounded candidate selection");
    }

    @Test
    void actualHybridConsumerReceivesTheTaggedProducerAndTrimsOnlyTheInternalSourceId() throws Exception {
        var fixture = fixture(HYBRID_SQL, true);
        var intent = intent("11", "content", "distributed");
        var context = fixture.context(intent, Map.of());
        var compiled = fixture.state().compilePlan(fixture.producer(), List.of(), context);
        var bound = bind(fixture, compiled, context, resolved(intent));
        compiled.requireResolvedFullText(bound);
        var edge = fixture.state().dag().findDownstreamEdge(fixture.producer().stageId());
        var consumer = fixture.state().dag().findStageNode(edge.downstreamStageId());
        recordProducer(fixture, bound.planBytes());
        var output = fixture.state().compilePlan(consumer, List.of("id", "distance"), context);
        assertThat(output.requiresFullTextResolution()).isFalse();
        var merged = RetrievalPlanBinder.bindDistributed(new RetrievalPlanBinder.DistributedRetrieval(
                output.serialize(), fixture.session().queryId(), consumer.stageId(), true, true,
                context.retrievalMerge(), Optional.empty(), Map.of()));
        var root = Plan.parseFrom(merged.planBytes()).getRelations(0).getRoot();
        assertThat(root.getNamesList()).containsExactly("id", "distance");
        assertThat(merged.operatorBindings()).singleElement().satisfies(operator ->
                assertThat(operator.getCapability().getCapabilityId()).contains("merge"));
        FullTextRetrievalMarkers.requireResolved(merged.planBytes());
    }

    @Test
    void hybridConsumerRejectsMissingOrNonCanonicalProducerTagWithoutRelaxingOrdinaryExchange() throws Exception {
        var fixture = fixture(HYBRID_SQL, true);
        var intent = intent("11", "content", "distributed");
        var context = fixture.context(intent, Map.of());
        var compiled = fixture.state().compilePlan(fixture.producer(), List.of(), context);
        var bound = bind(fixture, compiled, context, resolved(intent));
        var edge = fixture.state().dag().findDownstreamEdge(fixture.producer().stageId());
        var consumer = fixture.state().dag().findStageNode(edge.downstreamStageId());

        recordProducer(fixture, compiled.plan().toByteArray());
        assertThatThrownBy(() -> fixture.state().compilePlan(consumer, List.of("id", "distance"), context))
                .hasMessageContaining("exactly one canonical source tag");
        fixture.state().dispatched().clear();

        for (Expression tag : List.of(
                Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(7)).build(),
                org.pangrova.protocol.substrait.SubstraitRelationLayout.rootFieldReference(2))) {
            recordProducer(fixture, replaceSourceTag(bound.planBytes(), tag));
            assertThatThrownBy(() -> fixture.state().compilePlan(consumer, List.of("id", "distance"), context))
                    .hasMessageContaining("different candidate or source tag schema");
            fixture.state().dispatched().clear();
        }
        recordProducer(fixture, bound.planBytes());
        // An ordinary query cannot consume this tagged schema merely because
        // its visible prefix has the correct types.
        assertThatThrownBy(() -> fixture.state().compilePlan(consumer, List.of("id", "distance")))
                .hasMessageContaining("Live exchange input type differs from producer");
    }

    private static void recordProducer(Fixture fixture, byte[] plan) {
        var request = org.pangrova.coordinator.CanonicalTaskRequestTestFixture.request(
                "producer-task", fixture.session().queryId(), fixture.producer().stageId(), 0,
                org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ, plan);
        fixture.state().dispatched().add(new org.pangrova.execution.task.StageDispatchRecord(
                fixture.producer().stageId(), null, 0, 0, request));
    }

    private static byte[] replaceSourceTag(byte[] bytes, Expression tag) throws Exception {
        var plan = Plan.parseFrom(bytes);
        var root = plan.getRelations(0).getRoot();
        var exchange = root.getInput().getExchange();
        var set = exchange.getInput().getSet().toBuilder();
        for (int index = 0; index < set.getInputsCount(); index++) {
            var branch = set.getInputs(index).getProject();
            set.setInputs(index, Rel.newBuilder().setProject(branch.toBuilder()
                    .setExpressions(branch.getExpressionsCount() - 1, tag)));
        }
        return plan.toBuilder().setRelations(0, plan.getRelations(0).toBuilder().setRoot(
                root.toBuilder().setInput(Rel.newBuilder().setExchange(exchange.toBuilder()
                        .setInput(Rel.newBuilder().setSet(set)))))).build().toByteArray();
    }

    private static BoundExecutionPlan bind(Fixture fixture, CompiledStagePlan compiled, QueryExecutionScope context,
                                           Map<String, ResolvedRetrievalGeneration> artifacts) {
        var serialized = new SerializedPlanFragment(compiled.plan().toByteArray(),
                compiled.retrievalTopKHints(), compiled.aiInvocationHints());
        return context.retrievalMerge().isPresent()
                ? RetrievalPlanBinder.bindDistributed(new RetrievalPlanBinder.DistributedRetrieval(
                        serialized, fixture.session().queryId(), fixture.producer().stageId(), false, false,
                        context.retrievalMerge(), Optional.empty(), artifacts))
                : RetrievalPlanBinder.bindTypedCapabilities(
                        serialized, fixture.session().queryId(), fixture.producer().stageId(), artifacts);
    }

    private static Map<String, ResolvedRetrievalGeneration> resolved(RetrievalGenerationIntent intent) {
        // A typed immutable metadata fixture for the binder; actual publication and
        // worker materialization are independently qualified by their existing gates.
        var artifact = ArtifactBinding.newBuilder().setArtifactId(intent.artifactId())
                .setArtifactType(intent.artifactType()).setGeneration(intent.generation())
                .setSourceId(intent.sourceId()).setSourceSnapshot(intent.sourceSnapshot())
                .setFormat(BuiltInCapabilityCatalog.bm25ArtifactFormat())
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .addProperties(intent.invocationOptions().stream()
                        .filter(option -> option.getName().equals("analyzer")).findFirst().orElseThrow())
                .build();
        return Map.of(intent.planSourceKey(), new ResolvedRetrievalGeneration(intent, artifact, 1, 100));
    }

    private static RetrievalGenerationIntent intent(String snapshot, String column, String query) {
        var node = new FullTextScoringNode(TABLE, column, query, List.of())
                .withIndexBinding("text-index", 7, snapshot, snapshot, 1);
        var reranker = new RerankerPlanNode(new RerankerPlanNode.RrfStrategy(60),
                List.of(new RerankerPlanNode.FullTextSource(node)), 20, query, List.of());
        var intents = new RetrievalIntentCollector(null).collectRetrievalArtifactIntents(
                Optional.empty(), Optional.of(reranker), "tenant-a");
        assertThat(intents).hasSize(1);
        assertThat(intents.get(0).artifactType()).isEqualTo(GenerationOutputTypeIds.TEXT_INDEX);
        assertThat(intents.get(0).invocationOptions()).hasSize(4);
        return intents.get(0);
    }

    private static Fixture fixture(String sql, boolean hybrid) {
        var compiler = compiler();
        var plan = compiler.compileToPlannedQuery(sql);
        var dag = StageDAG.fromFragmentedPlan(plan.fragmentWithPhysicalRetrievalIdentity(2, hybrid));
        var producer = dag.stages().stream().filter(stage ->
                !stage.stagePlan().requireLiveFragment().splitSources().isEmpty()).findFirst().orElseThrow();
        var session = new QuerySession("text-producer-query", Map.of(),
                new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH), "tenant-a", Optional.empty(),
                new OtelExecutionTraceContextFactory().capture());
        var state = DAGExecutionState.create(new StageExecutionContext.Live(session), dag, compiler,
                null, null, ignored -> { });
        return new Fixture(state, producer, session, hybrid);
    }

    private static SqlCompiler compiler() {
        var columns = List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT, OptionalInt.of(1), null),
                new ConnectorTableMetadata.Column("content", PangrovaType.VARCHAR, OptionalInt.of(2), null),
                new ConnectorTableMetadata.Column("embedding", PangrovaType.VECTOR, OptionalInt.of(3), null));
        var metadata = new ConnectorTableMetadata(new SchemaTableName("schema", "docs"),
                List.of("id", "content", "embedding"), columns, Map.of());
        var identity = new ConnectorReadSchemaIdentity(
                new TableIdentity("TEST", "table-uuid", "file:///docs", "schema-1"),
                "test-field-namespace", columns, FieldIdStability.SELECTED_SOURCE);
        var binding = new ConnectorReadSelection(new ConnectorTableHandle() {},
                new ConnectorTableReadMetadata(metadata, TableDeclarationEvidence.EXACT),
                new TableStatistics(1000, 100000, 2, Map.of()), ReadSnapshotState.SNAPSHOT,
                OptionalLong.of(11), "source-1", Optional.of(identity), Optional.empty());
        var root = CalciteSchema.createRootSchema(false);
        root.plus().add("catalog", new AbstractSchema()).add("schema", new AbstractSchema())
                .add("docs", new AbstractTable() {
                    @Override
                    public RelDataType getRowType(RelDataTypeFactory factory) {
                        return factory.builder().add("id", SqlTypeName.BIGINT).add("content", SqlTypeName.VARCHAR)
                                .add("embedding", factory.createTypeWithNullability(
                                        factory.createArrayType(factory.createSqlType(SqlTypeName.REAL), -1), true))
                                .build();
                    }

                    @Override
                    public <T> T unwrap(Class<T> type) {
                        return type.isInstance(binding) ? type.cast(binding) : super.unwrap(type);
                    }
                });
        return new SqlCompiler(new PangrovaPlanner(root, List.of("catalog", "schema")),
                new SubstraitConverter(), new SubstraitPlanSerializer());
    }

    private record Fixture(DAGExecutionState state, StageNode producer, QuerySession session, boolean hybrid) {
        QueryExecutionScope context(RetrievalGenerationIntent intent, Map<String, Long> overrides) {
            Optional<RetrievalMergeIntent> merge = hybrid ? Optional.of(new RetrievalMergeIntent(
                    RetrievalMergeStrategy.RRF, 5, 60, List.of(
                            new RetrievalMergeIntent.Source("VECTOR:embedding", RetrievalSourceKind.VECTOR,
                                    ScoreDirection.SCORE_DIRECTION_LOWER_IS_BETTER, 1.0, 20),
                            new RetrievalMergeIntent.Source(intent.planSourceKey(), RetrievalSourceKind.FULL_TEXT,
                                    ScoreDirection.SCORE_DIRECTION_HIGHER_IS_BETTER, 1.0, 20)))) : Optional.empty();
            return new QueryExecutionScope(new StageExecutionContext.Live(session), overrides, null, List.of(),
                    null, List.of(intent), merge, Optional.empty());
        }
    }
}
