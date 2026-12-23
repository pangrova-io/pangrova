package org.pangrova.coordinator.feature;

import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;
import io.substrait.proto.RelRoot;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.generation.GeneratedBuildTestConnectors;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.planner.generation.TabularExportPlanBuilder;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.pangrova.planner.substrait.NativeDatasetSchemaCompiler;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.GeneratedColumnDefinition;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FeatureExportGeneratedColumnsTest {
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "sales", "documents");

    @Test
    void rejectsPhysicalPlaceholderInTheOriginalDurableExportOwner() {
        var graph = graph(ExecutionMode.EXECUTION_MODE_ASYNC, 2);
        assertThatThrownBy(() -> FeatureExportStageGraph.requireAdmitted(graph, TABLE.toString()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("retained generated-value");
    }

    @Test
    void rejectsPhysicalPlaceholderAtDurablePreparationEvenWithoutEarlyAdmission() {
        assertThatThrownBy(() -> prepare(graph(ExecutionMode.EXECUTION_MODE_ASYNC, 2)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("retained generated-value");
    }

    @Test
    void preservesUnusedAsyncAndStoredSynchronousAndWithoutGeneratedDeclaration() {
        for (var graph : List.of(graph(ExecutionMode.EXECUTION_MODE_ASYNC, 0),
                graph(ExecutionMode.EXECUTION_MODE_SYNC, 2), graph(null, 2))) {
            FeatureExportStageGraph.requireAdmitted(graph, TABLE.toString());
            var prepared = prepare(graph);
            assertThat(prepared.pages()).hasSize(1);
            assertThat(prepared.graph().stages().get(0).template().publicationReads()).isEmpty();
        }
    }

    private static FeatureExportStageGraph.Prepared prepare(AuthorizedStageGraph graph) {
        var terminal = TabularExportPlanBuilder.build(graph.stages().get(0).serializedPlan().planBytes());
        var sink = OperatorBinding.newBuilder().setPlanNodeId(terminal.planNodeId())
                .setCapability(terminal.capability()).build();
        var split = GenerationSplit.of("object", DataSplit.newBuilder().setDataObjectId("object")
                .setSourceId(TABLE.toString()).setFileDetail(FileSplitDetail.newBuilder().setScanPartition(
                        ScanPartitionDetail.newBuilder().setPhysicalRows(10))).build().toByteArray());
        return FeatureExportStageGraph.prepare(graph, "job", TABLE.toString(), List.of(split), sink, 2,
                Optional.empty(), Optional.empty());
    }

    private static AuthorizedStageGraph graph(ExecutionMode mode, int emitted) {
        Map<String, String> properties = mode == null ? Map.of() : GeneratedColumnMetadataCodec.encode(
                GeneratedColumnSet.newBuilder().setSchemaVersion(GeneratedColumnMetadataCodec.SCHEMA_VERSION)
                        .addDefinitions(GeneratedColumnDefinition.newBuilder().setTargetColumn("embedding")
                                .setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                                .setLogicalModelName("model").addSourceColumns("title").setExecutionMode(mode)
                                .setOutputType(VectorLogicalType.create(3))).build());
        var connector = new GeneratedBuildTestConnectors.SnapshotConnector(properties, "41", () -> {});
        var session = session();
        var metadata = connector.getMetadata(session);
        var selected = metadata.bindRead(session, metadata.getTableHandle(session,
                new SchemaTableName("sales", "documents")).withTimeTravelSnapshot("41"));
        var declaration = selected.declaration().requireExactDeclaration();
        var schema = NativeDatasetSchemaCompiler.compile(declaration.typedColumns()).schema();
        var name = declaration.columns().get(emitted);
        var read = ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "sales", "documents")))
                .setCommon(RelCommon.newBuilder().setEmit(RelCommon.Emit.newBuilder().addOutputMapping(emitted)));
        var plan = Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                .setInput(Rel.newBuilder().setRead(read)).addNames(name))).build();
        var source = new SplitSourceDescriptor(PlanningRelationAuthority.physical(TABLE),
                Constraint.EMPTY, List.of(name), Optional.of(selected));
        var stage = new AuthorizedStageGraph.SerializedStage(0, 1, "OUTPUT",
                new SerializedPlanFragment(plan.toByteArray(), List.of(), List.of()), List.of(source),
                List.of(name), List.of(), List.of(), 0, 0);
        return new AuthorizedStageGraph(StageTerminalPurpose.RELATIONAL_EXPORT, List.of(stage), List.of());
    }

    private static ConnectorSession session() {
        return new ConnectorSession() {
            @Override public String getUser() { return "builder"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("sales"); }
            @Override public Map<String, String> getProperties() { return Map.of(); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        };
    }
}
