package org.pangrova.coordinator.feature;

import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.planner.generation.TabularExportPlanBuilder;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class FeatureExportAllocationTest {
    private static final String SOURCE = "lake.raw.source";

    @Test
    void weightedManifestPartitionsKeepCompilerTopologyAndFreezeExactPages() {
        var graph = graph(2);
        var heavy = partition("z-large", 30_000_000);
        var medium = partition("b-medium", 20_000_000);
        var small1 = partition("a-small", 200);
        var small2 = partition("c-small", 100);
        var splits = List.of(small1, medium, heavy, small2);
        var allocation = FeatureExportStageGraph.fixedAllocation(graph, SOURCE, splits);
        assertThat(allocation.pages(0)).containsExactly(List.of(heavy), List.of(medium, small1, small2));
        var reordered = FeatureExportStageGraph.fixedAllocation(graph, SOURCE, List.of(small2, heavy, medium, small1));
        assertThat(reordered.pages(0)).isEqualTo(allocation.pages(0));
        assertThat(reordered.sha256()).isEqualTo(allocation.sha256());

        var terminal = TabularExportPlanBuilder.build(graph.stages().get(0).serializedPlan().planBytes());
        var sink = OperatorBinding.newBuilder().setPlanNodeId(terminal.planNodeId())
                .setCapability(terminal.capability()).build();
        var prepared = FeatureExportStageGraph.prepare(graph, "job", SOURCE, splits, sink, 2,
                Optional.empty(), Optional.of(allocation));
        assertThat(prepared.graph().stages().get(0).parallelism()).isEqualTo(2);
        assertThat(prepared.pages()).hasSize(2);
        assertThat(prepared.pages().get(0).splits()).isEqualTo(allocation.pages(0).get(0));
        assertThat(prepared.pages().get(1).splits()).isEqualTo(allocation.pages(0).get(1));
    }

    @Test
    void exactAllocationDigestChangesWithPhysicalManifestOrTopology() {
        var graph = graph(2);
        var splits = List.of(partition("x", 100), partition("y", 200));
        var allocation = FeatureExportStageGraph.fixedAllocation(graph, SOURCE, splits);
        var changed = FeatureExportStageGraph.fixedAllocation(graph, SOURCE,
                List.of(partition("x", 101), splits.get(1)));
        assertThat(changed.sha256()).isNotEqualTo(allocation.sha256());
        var topologyChanged = FeatureExportStageGraph.fixedAllocation(graph(3), SOURCE, splits);
        assertThat(topologyChanged.sha256()).isNotEqualTo(allocation.sha256());
        assertThat(topologyChanged.pages(0)).hasSize(3);
        assertThat(FeatureExportStageGraph.fixedAllocation(graph, SOURCE, List.of()).pages(0))
                .containsExactly(List.of(), List.of());
    }

    private static AuthorizedStageGraph graph(int parallelism) {
        var schema = NamedStruct.newBuilder().addNames("label")
                .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(Type.newBuilder().setI64(
                                Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addNames("lake").addNames("raw").addNames("source")))
                .build();
        var plan = Plan.newBuilder().addRelations(PlanRel.newBuilder()
                .setRoot(RelRoot.newBuilder().setInput(read).addNames("label"))).build();
        var source = new SplitSourceDescriptor("lake", "raw", "source", Constraint.EMPTY, List.of("label"),
                Optional.empty());
        return new AuthorizedStageGraph(StageTerminalPurpose.RELATIONAL_EXPORT,
                List.of(new AuthorizedStageGraph.SerializedStage(0, parallelism, "OUTPUT",
                        new SerializedPlanFragment(plan.toByteArray(), List.of(), List.of()), List.of(source),
                        List.of("label"), List.of(), List.of(), 0, 0)), List.of());
    }

    private static GenerationSplit partition(String id, long rows) {
        return GenerationSplit.of(id, DataSplit.newBuilder().setDataObjectId(id)
                .setFileDetail(FileSplitDetail.newBuilder().setScanPartition(
                        ScanPartitionDetail.newBuilder().setPhysicalRows(rows)))
                .build().toByteArray());
    }
}
