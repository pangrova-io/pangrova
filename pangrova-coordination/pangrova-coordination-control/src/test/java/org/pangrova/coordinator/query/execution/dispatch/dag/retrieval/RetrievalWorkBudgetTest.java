package org.pangrova.coordinator.query.execution.dispatch.dag.retrieval;

import org.pangrova.generation.api.dependency.GenerationDependencySet.NativeSourceIdentity;
import io.substrait.proto.Expression;
import io.substrait.proto.FetchRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.SortField;
import io.substrait.proto.SortRel;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.execution.stage.binding.RetrievalGenerationIntent;
import org.pangrova.planner.api.enums.RetrievalKind;
import org.pangrova.planner.api.enums.RetrievalScoreDirection;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.api.retrieval.RetrievalTopKPlanHint;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.retrieval.RetrievalTopKSpec;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.NamedValue;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.TypedValue;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetrievalWorkBudgetTest {
    private static final String VECTOR = "VECTOR:embedding";

    @Test
    void filteredTaskBudgetIsExactlyBoundedAcrossSourceObjects() {
        var capability = BuiltInCapabilityCatalog.filteredDiskAnnRetrievalPlanRef();
        var valid = intent(capability, 100, option("search_list_size", 50_000));
        assertThat(RetrievalWorkBudget.filteredCandidates(valid, 2, 100))
                .hasValue(RetrievalTopKSpec.MAX_CANDIDATE_ROWS);
        assertThat(RetrievalWorkBudget.eligible(valid, 2)).isTrue();
        assertThat(RetrievalWorkBudget.eligible(valid, 3)).isFalse();
        assertThat(RetrievalWorkBudget.eligible(valid, Long.MAX_VALUE)).isFalse();
        assertThat(RetrievalWorkBudget.eligible(valid, 0)).isFalse();
        var insufficient = intent(capability, 100, option("search_list_size", 49));
        assertThat(RetrievalWorkBudget.eligible(insufficient, 2)).isFalse();
        var overflow = intent(capability, 100, option("search_list_size", Long.MAX_VALUE));
        assertThat(RetrievalWorkBudget.eligible(overflow, Long.MAX_VALUE)).isFalse();
        assertThat(RetrievalWorkBudget.eligible(intent(capability, 100), 2)).isFalse();
    }

    @Test
    void graphSearchMustMeetActualCandidateKAndProbeBudgetRetainsItsOwnUnits() {
        var graph = List.of(BuiltInCapabilityCatalog.hnswRetrievalPlanRef(),
                BuiltInCapabilityCatalog.diskAnnRetrievalPlanRef());
        for (var capability : graph) {
            String parameter = capability.equals(graph.get(0)) ? "ef_search" : "search_list_size";
            assertThat(RetrievalWorkBudget.eligible(intent(capability, 100, option(parameter, 100)), 2)).isTrue();
            assertThat(RetrievalWorkBudget.eligible(intent(capability, 100, option(parameter, 99)), 2)).isFalse();
            assertThat(RetrievalWorkBudget.eligible(intent(capability, 100, option(parameter, 100_001)), 2)).isFalse();
            assertThat(RetrievalWorkBudget.eligible(intent(capability, 100), 2)).isFalse();
        }
        var ivf = BuiltInCapabilityCatalog.ivfPqRetrievalPlanRef();
        assertThat(RetrievalWorkBudget.eligible(intent(ivf, 100, option("nprobes", 4)), 2)).isTrue();
        assertThat(RetrievalWorkBudget.eligible(intent(ivf, 100, option("nprobes", 0)), 2)).isFalse();
        assertThat(RetrievalWorkBudget.eligible(intent(ivf, 100, option("nprobes", 4_097)), 2)).isFalse();
        assertThat(RetrievalWorkBudget.eligible(intent(ivf, 100_001, option("nprobes", 4)), 2)).isFalse();
        assertThat(RetrievalWorkBudget.eligible(intent(BuiltInCapabilityCatalog.bm25RetrievalPlanRef(), 100), 2))
                .isTrue(); // Mandatory text capability remains subject to its existing exact artifact requirement.
    }

    @Test
    void absentOptionalArtifactUsesActualExactTopKBindingWithNoGeneration() throws Exception {
        var bound = RetrievalPlanBinder.bindTypedCapabilities(fragment(), "query", 0, Map.of());
        assertThat(bound.operatorBindings()).singleElement().satisfies(binding -> {
            assertThat(binding.getCapability()).isEqualTo(BuiltInCapabilityCatalog.exactTopKPlanRef());
            assertThat(binding.getArtifactsCount()).isZero();
        });
        var relation = Plan.parseFrom(bound.planBytes()).getRelations(0).getRoot().getInput();
        var detail = relation.getExtensionSingle().getDetail().unpack(RelationDetailEnvelope.class);
        assertThat(detail.getRetrievalSource().getCandidateLimit()).isEqualTo(10);
        assertThat(detail.getRetrievalSource().getInvocation().getCapability())
                .isEqualTo(BuiltInCapabilityCatalog.exactTopKPlanRef());
    }

    @Test
    void directInvalidArtifactBindingRetainsFinalHardGuard() {
        var filtered = intent(BuiltInCapabilityCatalog.filteredDiskAnnRetrievalPlanRef(),
                10, option("search_list_size", 50_001));
        var artifact = new ResolvedRetrievalGeneration(filtered, ArtifactBinding.getDefaultInstance(), 2, 20);
        assertThatThrownBy(() -> RetrievalPlanBinder.bindTypedCapabilities(fragment(), "query", 0,
                Map.of(VECTOR, artifact))).isInstanceOf(PangrovaException.class)
                .hasMessageContaining("Filtered retrieval work exceeds the bounded task contract");
        var graph = intent(BuiltInCapabilityCatalog.hnswRetrievalPlanRef(), 10, option("ef_search", 9));
        var badGraph = new ResolvedRetrievalGeneration(graph, ArtifactBinding.getDefaultInstance(), 2, 20);
        assertThatThrownBy(() -> RetrievalPlanBinder.bindTypedCapabilities(fragment(), "query", 0,
                Map.of(VECTOR, badGraph))).isInstanceOf(PangrovaException.class)
                .hasMessageContaining("Retrieval artifact work exceeds the bounded Native Top-K contract");
    }

    private static RetrievalGenerationIntent intent(CapabilityRef capability, int candidates, NamedValue... options) {
        return new RetrievalGenerationIntent("tenant", VECTOR, "artifact", "VECTOR_INDEX", "1", "table", "snapshot", new NativeSourceIdentity("selected-fixture-source", "a".repeat(64)),
                capability, List.of(options), candidates);
    }

    private static NamedValue option(String name, long value) {
        return NamedValue.newBuilder().setName(name)
                .setValue(TypedValue.newBuilder().setType(LogicalType.newBuilder().setCanonicalSql("BIGINT"))
                        .setInt64Value(value)).build();
    }

    private static SerializedPlanFragment fragment() {
        NamedStruct schema = NamedStruct.newBuilder().addNames("id").addNames("score")
                .setStruct(Type.Struct.newBuilder()
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))
                        .addTypes(Type.newBuilder().setFp64(Type.FP64.newBuilder()
                                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addNames("items"))).build();
        var sort = Rel.newBuilder().setSort(SortRel.newBuilder().setInput(read).addSorts(
                SortField.newBuilder().setExpr(SubstraitRelationLayout.rootFieldReference(1))
                        .setDirection(SortField.SortDirection.SORT_DIRECTION_ASC_NULLS_LAST))).build();
        var fetch = Rel.newBuilder().setFetch(FetchRel.newBuilder().setInput(sort).setOffsetExpr(integer(0))
                .setCountExpr(integer(10))).build();
        var plan = Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(
                RelRoot.newBuilder().setInput(fetch).addNames("id").addNames("score"))).build();
        return new SerializedPlanFragment(plan.toByteArray(), List.of(new RetrievalTopKPlanHint(
                RetrievalKind.VECTOR, VECTOR, 1, 10, RetrievalScoreDirection.LOWER_IS_BETTER,
                List.of(0), schema.toByteArray())));
    }

    private static Expression integer(long value) {
        return Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(value)).build();
    }
}
