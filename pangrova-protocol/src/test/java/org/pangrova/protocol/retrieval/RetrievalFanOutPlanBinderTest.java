package org.pangrova.protocol.retrieval;

import java.util.List;

import io.substrait.proto.Expression;
import io.substrait.proto.FetchRel;
import io.substrait.proto.FilterRel;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SortField;
import io.substrait.proto.SortRel;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.NamedValue;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.ScoreDirection;
import org.pangrova.protocol.v2.TypedValue;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetrievalFanOutPlanBinderTest {

    @Test
    void createsIndependentVectorAndBm25BranchesBelowOneExchange() throws Exception {
        NamedStruct schema = candidateSchema();
        RetrievalTopKSpec vector = RetrievalTopKSpec.exact(
                1, 40, ScoreDirection.SCORE_DIRECTION_LOWER_IS_BETTER,
                List.of(0), schema.toByteArray());
        RetrievalTopKSpec text = RetrievalTopKSpec.artifact(
                1, 10, 80, ScoreDirection.SCORE_DIRECTION_HIGHER_IS_BETTER,
                List.of(0), schema.toByteArray(),
                new RetrievalTopKSpec.PublishedGenerationInput(
                        "catalog.schema.docs",
                        BuiltInCapabilityCatalog.bm25RetrievalPlanRef(),
                        bm25Options(), ArtifactBinding.getDefaultInstance(),
                        "bm25-shard-exact", 10, 1.0, 10));

        BoundExecutionPlan bound = RetrievalFanOutPlanBinder.bindExecution(
                producerPlan(schema),
                new RetrievalFanOutSpec(List.of(
                        new RetrievalFanOutSpec.Source("vector", vector),
                        new RetrievalFanOutSpec.Source("text", text))),
                "query-1-stage-0");

        Rel exchange = Plan.parseFrom(bound.planBytes()).getRelations(0)
                .getRoot().getInput();
        assertThat(exchange.hasExchange()).isTrue();
        assertThat(org.pangrova.protocol.substrait.SubstraitRelationLayout.describe(exchange)
                .outputSchema()).isEqualTo(RetrievalFanOutPlanBinder.candidateSchema(vector));
        Rel union = exchange.getExchange().getInput();
        assertThat(union.hasSet()).isTrue();
        assertThat(union.getSet().getInputsCount()).isEqualTo(2);
        assertThat(union.getSet().getInputsList()).allSatisfy(branch -> {
            assertThat(branch.hasProject()).isTrue();
            assertThat(branch.getProject().getExpressionsCount()).isEqualTo(3);
            assertThat(branch.getProject().getExpressions(2).getLiteral().getString())
                    .isIn("vector", "text");
            assertThat(branch.getProject().getInput().hasExtensionSingle()).isTrue();
            assertThat(branch.getProject().getCommon().getEmit().getOutputMappingList())
                    .containsExactly(2, 3, 4);
            assertThat(branch.getProject().getExpressions(0).getSelection().hasRootReference()).isTrue();
        });
        assertThat(bound.operatorBindings()).hasSize(2);
        assertThat(union.getSet().getInputsList())
                .extracting(RetrievalFanOutPlanBinderTest::candidateLimit)
                .containsExactlyInAnyOrder(40L, 80L);
        assertThat(RetrievalFanOutPlanBinder.candidateSchema(vector).getNamesList())
                .containsExactly("id", "proj_1",
                        RetrievalFanOutPlanBinder.sourceFieldName(vector));
    }

    @Test
    void remapsMatchThroughFilterEmitAndProjectAliasesWithoutDroppingScalarPredicate() throws Exception {
        NamedStruct schema = candidateSchema();
        var bound = RetrievalFanOutPlanBinder.bindExecution(
                projectedProducer(schema, true), fanOut(schema), "projection-qualified");
        var exchange = Plan.parseFrom(bound.planBytes()).getRelations(0).getRoot().getInput();
        var branches = exchange.getExchange().getInput().getSet().getInputsList();
        assertThat(branches).hasSize(2);
        for (var branch : branches) {
            var candidate = branch.getProject().getInput().getExtensionSingle().getInput();
            var innerProject = candidate.getProject().getInput().getProject();
            var filter = innerProject.getInput().getFilter();
            var conjuncts = filter.getCondition().getScalarFunction().getArgumentsList();
            assertThat(conjuncts).hasSize(2);
            assertThat(conjuncts.get(0).getValue().getLiteral().getBoolean()).isTrue();
            // The ordinary id > 0 restriction remains exactly the same on both source branches.
            assertThat(conjuncts.get(1).getValue()).isEqualTo(positiveId());
            var read = filter.getInput().getRead();
            assertThat(read.getNamedTable().getNamesList()).containsExactly("catalog", "schema", "docs");
            if (branch.getProject().getExpressions(2).getLiteral().getString().equals("text")) {
                assertThat(read.getBaseSchema().getNamesList()).containsExactly("id", "content", "embedding",
                        BuiltInCapabilityIdentifiers.MATERIALIZED_RETRIEVAL_SCORE_COLUMN);
                // Materialized score now travels through the filter and projection without
                // changing original visible ordinals or evaluating a different source.
                assertThat(SubstraitRelationLayout.describe(candidate).outputSchema()).isEqualTo(schema);
                assertThat(SubstraitFieldReference.directFieldIndex(
                        candidate.getProject().getExpressions(1).getCast().getInput())).isEqualTo(3);
            } else {
                assertThat(read.getBaseSchema().getNamesList()).containsExactly("id", "content", "embedding");
                assertThat(candidate.getProject().getExpressions(1).getScalarFunction()
                        .getFunctionReference()).isEqualTo(2);
            }
        }
        assertThat(SubstraitRelationLayout.describe(exchange).outputSchema())
                .isEqualTo(RetrievalFanOutPlanBinder.candidateSchema(fanOut(schema).sources().get(0).binding()));
    }

    @Test
    void rejectsWhenProjectedMatchSourceIsNoLongerAvailableAsAnUnmodifiedField() throws Exception {
        NamedStruct schema = candidateSchema();
        assertThatThrownBy(() -> RetrievalFanOutPlanBinder.bindExecution(
                projectedProducer(schema, false), fanOut(schema), "projection-unavailable"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unmodified MATCH source column");
    }

    private static RetrievalFanOutSpec fanOut(NamedStruct schema) {
        var vector = RetrievalTopKSpec.exact(1, 40, ScoreDirection.SCORE_DIRECTION_LOWER_IS_BETTER,
                List.of(0), schema.toByteArray());
        var text = RetrievalTopKSpec.artifact(1, 10, 80, ScoreDirection.SCORE_DIRECTION_HIGHER_IS_BETTER,
                List.of(0), schema.toByteArray(), new RetrievalTopKSpec.PublishedGenerationInput(
                        "catalog.schema.docs", BuiltInCapabilityCatalog.bm25RetrievalPlanRef(), bm25Options(),
                        ArtifactBinding.getDefaultInstance(), "bm25-shard-exact", 10, 1.0, 10));
        return new RetrievalFanOutSpec(List.of(new RetrievalFanOutSpec.Source("vector", vector),
                new RetrievalFanOutSpec.Source("text", text)));
    }

    private static Expression positiveId() {
        return call(3, Type.newBuilder().setBool(Type.Boolean.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build(),
                field(0), Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(0)).build());
    }

    private static byte[] projectedProducer(NamedStruct schema, boolean retainText) throws Exception {
        Plan original = Plan.parseFrom(producerPlan(schema));
        var root = original.getRelations(0).getRoot();
        var exchange = root.getInput().getExchange();
        var fetch = exchange.getInput().getFetch();
        var sort = fetch.getInput().getSort();
        var outer = sort.getInput().getProject();
        var originalFilter = outer.getInput().getFilter();
        // The filter's condition uses [id, content, embedding], but its output is
        // [embedding, id, content]. The subsequent projection aliases/reorders again.
        Rel reordered = Rel.newBuilder().setFilter(originalFilter.toBuilder()
                .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder()
                        .addAllOutputMapping(List.of(2, 0, 1))))
                .setCondition(call(4, Type.newBuilder().setBool(Type.Boolean.newBuilder()
                                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build(),
                        originalFilter.getCondition(), positiveId()))).build();
        var inner = ProjectRel.newBuilder().setInput(reordered);
        if (retainText) {
            inner.addExpressions(field(2)).addExpressions(field(1)).addExpressions(field(0))
                    .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder()
                            .addAllOutputMapping(List.of(3, 4, 5))));
        } else {
            inner.addExpressions(field(1)).addExpressions(field(0))
                    .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder()
                            .addAllOutputMapping(List.of(3, 4))));
        }
        int idField = retainText ? 1 : 0;
        int vectorField = retainText ? 2 : 1;
        int inputCount = retainText ? 3 : 2;
        var projected = Rel.newBuilder().setProject(outer.toBuilder()
                .setInput(Rel.newBuilder().setProject(inner))
                .setExpressions(0, field(idField))
                .setExpressions(1, call(2, fp64(), field(vectorField), stringLiteral("query-vector")))
                .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder()
                        .addOutputMapping(inputCount).addOutputMapping(inputCount + 1)))).build();
        var rewritten = Rel.newBuilder().setExchange(exchange.toBuilder().setInput(
                Rel.newBuilder().setFetch(fetch.toBuilder().setInput(
                        Rel.newBuilder().setSort(sort.toBuilder().setInput(projected)))))).build();
        return original.toBuilder().addExtensions(function(3, "gt")).addExtensions(function(4, "and"))
                .setRelations(0, original.getRelations(0).toBuilder().setRoot(root.toBuilder().setInput(rewritten)))
                .build().toByteArray();
    }

    private static long candidateLimit(Rel branch) {
        try {
            return branch.getProject().getInput().getExtensionSingle().getDetail()
                    .unpack(RelationDetailEnvelope.class)
                    .getRetrievalSource().getCandidateLimit();
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new AssertionError(failure);
        }
    }

    @Test
    void rejectsUnspecifiedScoreNullabilityBeforeRewritingBranches() {
        var schema = candidateSchema().toBuilder().setStruct(candidateSchema().getStruct()
                .toBuilder().setTypes(1, Type.newBuilder().setFp64(Type.FP64.newBuilder()))).build();
        var first = RetrievalTopKSpec.exact(1, 40, ScoreDirection.SCORE_DIRECTION_LOWER_IS_BETTER,
                List.of(0), schema.toByteArray());
        var second = RetrievalTopKSpec.exact(1, 80, ScoreDirection.SCORE_DIRECTION_LOWER_IS_BETTER,
                List.of(0), schema.toByteArray());
        var fanOut = new RetrievalFanOutSpec(List.of(new RetrievalFanOutSpec.Source("first", first),
                new RetrievalFanOutSpec.Source("second", second)));
        assertThatThrownBy(() -> RetrievalFanOutPlanBinder.bindExecution(producerPlan(schema), fanOut, "query"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("explicit compatible nullability");
    }

    private static byte[] producerPlan(NamedStruct schema) {
        Rel read = Rel.newBuilder().setRead(ReadRel.newBuilder()
                .setBaseSchema(NamedStruct.newBuilder()
                        .addNames("id").addNames("content").addNames("embedding")
                        .setStruct(Type.Struct.newBuilder()
                                .addTypes(i64()).addTypes(string()).addTypes(string())))
                .setNamedTable(ReadRel.NamedTable.newBuilder()
                        .addNames("catalog").addNames("schema").addNames("docs")))
                .build();
        Expression match = call(1, Type.newBuilder().setBool(
                        Type.Boolean.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build(),
                field(1), stringLiteral("distributed"));
        Rel filter = Rel.newBuilder().setFilter(FilterRel.newBuilder()
                .setInput(read).setCondition(match)).build();
        Expression distance = call(2, fp64(),
                field(2), stringLiteral("query-vector"));
        Rel project = Rel.newBuilder().setProject(ProjectRel.newBuilder()
                .setInput(filter).addExpressions(field(0)).addExpressions(distance)
                .setCommon(io.substrait.proto.RelCommon.newBuilder().setEmit(
                        io.substrait.proto.RelCommon.Emit.newBuilder().addOutputMapping(3).addOutputMapping(4)))).build();
        Rel sort = Rel.newBuilder().setSort(SortRel.newBuilder()
                .setInput(project)
                .addSorts(SortField.newBuilder().setExpr(field(1))
                        .setDirection(SortField.SortDirection
                                .SORT_DIRECTION_ASC_NULLS_LAST))).build();
        Rel fetch = Rel.newBuilder().setFetch(FetchRel.newBuilder()
                .setInput(sort).setCountExpr(SubstraitFetchBounds.literal(10))).build();
        Rel exchange = Rel.newBuilder().setExchange(
                io.substrait.proto.ExchangeRel.newBuilder().setInput(fetch)
                        .setRoundRobin(io.substrait.proto.ExchangeRel
                                .RoundRobin.newBuilder())).build();
        return Plan.newBuilder()
                .addExtensions(function(1, "match"))
                .addExtensions(function(2, "l2_distance"))
                .addRelations(io.substrait.proto.PlanRel.newBuilder()
                        .setRoot(io.substrait.proto.RelRoot.newBuilder()
                                .setInput(exchange)
                                .addAllNames(schema.getNamesList())))
                .build().toByteArray();
    }

    private static SimpleExtensionDeclaration function(int anchor, String name) {
        return SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                SimpleExtensionDeclaration.ExtensionFunction.newBuilder()
                        .setFunctionAnchor(anchor).setName(name)).build();
    }

    private static Expression call(
            int anchor, Type outputType, Expression first, Expression second) {
        return Expression.newBuilder().setScalarFunction(
                Expression.ScalarFunction.newBuilder()
                        .setFunctionReference(anchor)
                        .addArguments(FunctionArgument.newBuilder().setValue(first))
                        .addArguments(FunctionArgument.newBuilder().setValue(second))
                        .setOutputType(outputType)).build();
    }

    private static Expression field(int index) {
        return org.pangrova.protocol.substrait.SubstraitRelationLayout.rootFieldReference(index);
    }

    private static Expression stringLiteral(String value) {
        return Expression.newBuilder().setLiteral(
                Expression.Literal.newBuilder().setString(value)).build();
    }

    private static List<NamedValue> bm25Options() {
        return List.of(
                stringOption("query_text", "distributed"),
                stringOption("analyzer", "standard-v1"),
                doubleOption("k1", 1.2),
                doubleOption("b", 0.75));
    }

    private static NamedValue stringOption(String name, String value) {
        return NamedValue.newBuilder().setName(name).setValue(
                TypedValue.newBuilder().setStringValue(value)).build();
    }

    private static NamedValue doubleOption(String name, double value) {
        return NamedValue.newBuilder().setName(name).setValue(
                TypedValue.newBuilder().setDoubleValue(value)).build();
    }

    private static NamedStruct candidateSchema() {
        return NamedStruct.newBuilder().addNames("id").addNames("proj_1")
                .setStruct(Type.Struct.newBuilder().addTypes(i64()).addTypes(fp64()))
                .build();
    }

    private static Type i64() {
        return Type.newBuilder().setI64(Type.I64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
    }

    private static Type fp64() {
        return Type.newBuilder().setFp64(Type.FP64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
    }

    private static Type string() {
        return Type.newBuilder().setString(Type.String.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
    }
}
