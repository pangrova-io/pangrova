package org.pangrova.coordinator.feature;

import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.RelRoot;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.generation.read.GeneratedValueGenerationBindingResolver;
import org.pangrova.generation.execution.template.GenerationStageTemplateCodec;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.generation.TabularExportPlanBuilder;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.RelationDetailEnvelope;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Receives the original real PG publication and selected connector declaration; no Worker byte-read claim. */
public final class GeneratedExportTemplateFixture {
    private GeneratedExportTemplateFixture() {}

    public static void verify(GeneratedValueGenerationBindingResolver resolver, ConnectorReadSelection selected,
            List<DataSplit> splits, String tenant, String source, String column,
            GeneratedValueGenerationBindingResolver.ResolvedRead original) throws Exception {
        var table = QualifiedTableName.resolve(List.of(source.split("\\.")));
        var declaration = selected.declaration().requireExactDeclaration();
        var schema = NativeDatasetSchemaCompiler.compile(declaration.typedColumns()).schema();
        int target = declaration.columns().indexOf(column);
        assertThat(target).isGreaterThanOrEqualTo(0);
        assertThat(schema.getStruct().getTypes(target).hasList()).isTrue();
        var read = ReadRel.newBuilder().setBaseSchema(schema).setNamedTable(
                ReadRel.NamedTable.newBuilder().addAllNames(List.of(table.catalog(), table.schema(), table.table())))
                .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder().addOutputMapping(target)));
        var plan = Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                .setInput(Rel.newBuilder().setRead(read)).addNames(column))).build();
        var descriptor = new SplitSourceDescriptor(PlanningRelationAuthority.physical(table),
                Constraint.EMPTY, List.of(column), Optional.of(selected));
        var stage = new AuthorizedStageGraph.SerializedStage(0, 1, "OUTPUT",
                new SerializedPlanFragment(plan.toByteArray(), List.of(), List.of()), List.of(descriptor),
                List.of(column), List.of(), List.of(), 0, 0);
        var sink = OperatorBinding.newBuilder().setPlanNodeId(TabularExportPlanBuilder.PLAN_NODE_ID)
                .setCapability(BuiltInCapabilityCatalog.tabularExportPlanRef()).build();
        var prepared = FeatureExportStageGraph.prepareUnsignedGeneratedStage(
                stage, sink, tenant, Map.of(source, splits), resolver);
        assertThat(prepared.operatorBindings()).hasSize(2);
        assertThat(prepared.operatorBindings().get(0).getArtifactsList()).containsExactly(original.artifact());
        assertThat(prepared.operatorBindings().get(1)).isEqualTo(sink);
        var frozen = GenerationStageTemplateCodec.freeze(prepared, List.of());
        assertThat(frozen.publicationReads()).singleElement().satisfies(pointer ->
                assertThat(pointer.manifestSha256()).isEqualTo(original.artifact().getReadEpoch()));
        assertThat(original.artifact().getSplitObjectsCount()).isZero();
        var actual = Plan.parseFrom(prepared.planBytes()).getRelations(0).getRoot().getInput().getExtensionSingle();
        assertThat(actual.getDetail().unpack(RelationDetailEnvelope.class).getArtifactBuild().getInputFieldsList())
                .containsExactly(column);
        assertThat(SubstraitRelationLayout.describe(actual.getInput()).outputSchema()).isEqualTo(
                SubstraitRelationLayout.rootSchema(plan.getRelations(0).getRoot()));
        assertThatThrownBy(() -> FeatureExportStageGraph.prepareUnsignedGeneratedStage(
                stage, sink, tenant, Map.of(source, splits.subList(0, 1)), resolver))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("exactly cover");
    }
}
