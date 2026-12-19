package org.pangrova.coordinator.generation;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.pangrova.planner.enums.StageTerminalPurpose;

import io.substrait.proto.Plan;
import org.pangrova.planner.analysis.AuthorizedRelation;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Pure compiler-port contract fixture; SQL policy enforcement is verified by the actual E2E dispatcher. */
final class GeneratedProtectedInputFixtures {
    private GeneratedProtectedInputFixtures() {}

    static DeferredAuthorizationScope.PolicySnapshot observations() {
        return new DeferredAuthorizationScope.PolicySnapshot(Optional.empty(),
                Map.of("title", Optional.empty(), "body", Optional.empty(), "embedding", Optional.empty()));
    }

    static AuthorizedRelation compiled() {
        return compiled(List.of("title", "body"), GeneratedBuildTestConnectors.sdkColumns(),
                List.of("title", "body", "embedding"));
    }

    static AuthorizedRelation compiled(List<String> output, List<ConnectorTableMetadata.Column> fields, List<String> columns) {
        return compiled(output, fields, columns, Optional.empty());
    }

    static AuthorizedRelation compiled(List<String> output, List<ConnectorTableMetadata.Column> fields,
            List<String> columns, Optional<org.pangrova.connector.api.metadata.table.ConnectorReadSelection> selected) {
        var schema = org.pangrova.planner.substrait.NativeDatasetSchemaCompiler.compile(fields).schema();
        var masks = new java.util.HashMap<String, Optional<String>>();
        columns.forEach(column -> masks.put(column, Optional.empty()));
        var observations = new DeferredAuthorizationScope.PolicySnapshot(Optional.empty(), masks);
        var emit = io.substrait.proto.RelCommon.Emit.newBuilder();
        var fieldNames = fields.stream().map(ConnectorTableMetadata.Column::name).toList();
        output.forEach(column -> emit.addOutputMapping(fieldNames.indexOf(column)));
        var read = io.substrait.proto.ReadRel.newBuilder().setBaseSchema(schema).setNamedTable(
                io.substrait.proto.ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "sales", "documents")));
        var project = io.substrait.proto.ProjectRel.newBuilder().setInput(io.substrait.proto.Rel.newBuilder().setRead(read))
                .setCommon(io.substrait.proto.RelCommon.newBuilder().setEmit(emit));
        var plan = Plan.newBuilder().addRelations(io.substrait.proto.PlanRel.newBuilder().setRoot(
                io.substrait.proto.RelRoot.newBuilder().setInput(io.substrait.proto.Rel.newBuilder().setProject(project))
                        .addAllNames(output)));
        SubstraitProtocolVersion.stamp(plan);
        byte[] bytes = plan.build().toByteArray();
        var source = new SplitSourceDescriptor(PlanningRelationAuthority.physical(new QualifiedTableName("lake", "sales", "documents")), Constraint.EMPTY, columns, selected);
        var graph = new AuthorizedStageGraph(StageTerminalPurpose.RELATIONAL_EXPORT,
                List.of(new AuthorizedStageGraph.SerializedStage(0, 1, "OUTPUT",
                        new SerializedPlanFragment(bytes, List.of(), List.of()), List.of(source),
                        output, List.of(), List.of(), 0, 0)), List.of());
        return new AuthorizedRelation(bytes, List.of(source), output,
                output.stream().map(ignored -> "VARCHAR").toList(), "0".repeat(64), true,
                Map.of(source.qualifiedName(), schema.toByteArray()),
                Map.of(source.qualifiedName(), observations), graph);
    }
}
