package org.pangrova.coordinator.feature;

import com.google.protobuf.ByteString;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.AiInvocationOperatorBinder;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.planner.analysis.AuthorizedStageGraph;
import org.pangrova.planner.analysis.SplitSourceDescriptor;
import org.pangrova.planner.api.enums.AiInvocationOperation;
import org.pangrova.planner.api.enums.RetrievalKind;
import org.pangrova.planner.api.enums.RetrievalScoreDirection;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.planner.api.invocation.AiInvocationPlanHint;
import org.pangrova.planner.api.result.ResultColumnModel;
import org.pangrova.planner.api.retrieval.RetrievalTopKPlanHint;
import org.pangrova.planner.enums.StageTerminalPurpose;
import org.pangrova.planner.generation.TabularExportPlanBuilder;
import org.pangrova.planner.metadata.catalog.PlanningRelationAuthority;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.execution.BoundExecutionPlan;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.CapabilityLimits;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.ModelAvailability;
import org.pangrova.protocol.v2.ModelCapabilityContract;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.ResultColumnLogicalType;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.VersionedRef;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Model, result-column and retrieval export admission consumes only exact owner-frozen bindings. */
class FeatureExportModelBindingTest {
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "raw", "source");
    private static final String SOURCE = TABLE.toString();
    private static final UserIdentity USER = new UserIdentity("ai-user", Set.of(), Map.of(), Instant.EPOCH);

    @Test
    void modelStageRequiresExactFrozenBindingAndFreezesTheObservedModelSnapshot() {
        var hint = new AiInvocationPlanHint("ai-invoke-0", "ai_complete", "catalog.chat",
                AiInvocationOperation.TEXT_GENERATION, false);
        var graph = graph(List.of(), List.of(hint), List.of(), List.of());
        assertThatThrownBy(() -> FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE)))
                .hasMessageContaining("actual frozen current model bindings");

        var availability = model("catalog.chat", BuiltInCapabilityCatalog.aiTextGenerationPlanRef(),
                varcharOutput());
        var binding = AiInvocationOperatorBinder.bindQuery(hint, selector(availability), USER);
        var snapshot = snapshot(availability, "catalog-incarnation-1");
        var resolved = new BoundExecutionPlan(plan(), List.of(binding));
        FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE), false,
                Map.of(0, resolved), List.of(snapshot));

        var prepared = FeatureExportStageGraph.prepare(graph, "model-job", Map.of(SOURCE, List.of(split())),
                sink(graph), 1, Optional.empty(), Optional.empty(), 0,
                Optional.empty(), Map.of(0, resolved), List.of(snapshot));
        assertThat(prepared.graph().modelSnapshots()).containsExactly(snapshot);
        var frozen = org.pangrova.generation.execution.template.GenerationStageTemplateCodec.read(
                prepared.graph().requireStage(0), prepared.graph().modelSnapshots());
        assertThat(frozen.operatorBindings())
                .filteredOn(OperatorBinding::hasModel)
                .singleElement()
                .satisfies(operator -> {
                    assertThat(operator.getPlanNodeId()).isEqualTo("ai-invoke-0");
                    assertThat(operator.getModel().getModel().getId()).isEqualTo("catalog.chat");
                    assertThat(operator.getModel().getModel().getVersion()).isEqualTo("v7");
                });

        var wrongSnapshot = new ModelSnapshot("catalog.chat", "catalog-incarnation-1", 7, "v7", "f".repeat(64));
        assertThatThrownBy(() -> FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE), false,
                Map.of(0, resolved), List.of(wrongSnapshot)))
                .hasMessageContaining("frozen current owner contract");
        assertThatThrownBy(() -> FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE), false,
                Map.of(0, resolved), List.of()))
                .hasMessageContaining("frozen current owner contract");
        var changedModel = binding.toBuilder().setModel(binding.getModel().toBuilder()
                .setModel(binding.getModel().getModel().toBuilder().setId("catalog.other"))).build();
        assertThatThrownBy(() -> FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE), false,
                Map.of(0, new BoundExecutionPlan(plan(), List.of(changedModel))), List.of(snapshot)))
                .hasMessageContaining("frozen current owner contract");
        var changedNode = binding.toBuilder().setPlanNodeId("ai-invoke-other").build();
        assertThatThrownBy(() -> FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE), false,
                Map.of(0, new BoundExecutionPlan(plan(), List.of(changedNode))), List.of(snapshot)))
                .hasMessageContaining("exact frozen model binding");
    }

    @Test
    void embeddingResultColumnModelRequiresExactBoundVectorOutput() {
        var hint = new AiInvocationPlanHint("ai-embed-0", "ai_embed", "catalog.embed",
                AiInvocationOperation.EMBEDDING, false);
        var graph = graph(List.of(), List.of(hint), List.of(new ResultColumnModel(0, "catalog.embed")), List.of());
        var availability = model("catalog.embed", BuiltInCapabilityCatalog.aiEmbeddingPlanRef(),
                VectorLogicalType.create(3));
        var binding = AiInvocationOperatorBinder.bindQuery(hint, selector(availability), USER);
        var snapshot = snapshot(availability, "embed-incarnation-1");
        var resultType = ResultColumnLogicalType.newBuilder().setColumnIndex(0)
                .setLogicalType(binding.getModel().getOutputType()).build();
        var resolved = new BoundExecutionPlan(plan(), List.of(binding), List.of(resultType));
        FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE), false,
                Map.of(0, resolved), List.of(snapshot));

        var wrongType = ResultColumnLogicalType.newBuilder().setColumnIndex(0)
                .setLogicalType(VectorLogicalType.create(4)).build();
        assertThatThrownBy(() -> FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE), false,
                Map.of(0, new BoundExecutionPlan(plan(), List.of(binding), List.of(wrongType))),
                List.of(snapshot))).hasMessageContaining("result column bindings");
        assertThatThrownBy(() -> FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE), false,
                Map.of(0, new BoundExecutionPlan(plan(), List.of(binding), List.of())), List.of(snapshot)))
                .hasMessageContaining("result column bindings");
    }

    @Test
    void exactRetrievalConsumesVerifiedUnchangedFrozenPlanOnly() {
        var schema = NamedStruct.newBuilder().addNames("label").addNames("score")
                .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()))
                        .addTypes(Type.newBuilder().setFp64(Type.FP64.newBuilder()))).build();
        var hint = new RetrievalTopKPlanHint(RetrievalKind.EXACT, "", 1, 5,
                RetrievalScoreDirection.HIGHER_IS_BETTER, List.of(0), schema.toByteArray());
        var graph = graph(List.of(hint), List.of(), List.of(), List.of());
        assertThatThrownBy(() -> FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE)))
                .hasMessageContaining("actual frozen current model bindings");
        FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE), false,
                Map.of(0, new BoundExecutionPlan(plan(), List.of())), List.of());
        var changed = plan();
        changed[changed.length - 1] = (byte) (changed[changed.length - 1] ^ 1);
        assertThatThrownBy(() -> FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE), false,
                Map.of(0, new BoundExecutionPlan(changed, List.of())), List.of()))
                .hasMessageContaining("retrieval");
    }

    private static AuthorizedStageGraph graph(List<RetrievalTopKPlanHint> retrieval,
            List<AiInvocationPlanHint> ai, List<ResultColumnModel> resultModels,
            List<ResultColumnLogicalType> resultTypes) {
        var descriptor = new SplitSourceDescriptor(PlanningRelationAuthority.physical(TABLE), Constraint.EMPTY,
                List.of("label"), Optional.empty());
        var stage = new AuthorizedStageGraph.SerializedStage(0, 1, "OUTPUT",
                new SerializedPlanFragment(plan(), retrieval, ai), List.of(descriptor), List.of("label"),
                resultModels, resultTypes, 0, 0);
        return new AuthorizedStageGraph(StageTerminalPurpose.RELATIONAL_EXPORT, List.of(stage), List.of());
    }

    private static byte[] plan() {
        var schema = NamedStruct.newBuilder().addNames("label")
                .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)))).build();
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "raw", "source")))).build();
        return Plan.newBuilder().addRelations(PlanRel.newBuilder()
                .setRoot(RelRoot.newBuilder().setInput(read).addNames("label"))).build().toByteArray();
    }

    private static OperatorBinding sink(AuthorizedStageGraph graph) {
        var terminal = TabularExportPlanBuilder.build(graph.stages().get(0).serializedPlan().planBytes());
        return OperatorBinding.newBuilder().setPlanNodeId(terminal.planNodeId())
                .setCapability(terminal.capability()).build();
    }

    private static GenerationSplit split() {
        return GenerationSplit.of("object", DataSplit.newBuilder().setDataObjectId("object")
                .setSourceId(SOURCE).setFileDetail(FileSplitDetail.newBuilder().setScanPartition(
                        ScanPartitionDetail.newBuilder().setPhysicalRows(10))).build().toByteArray());
    }

    private static ModelAvailability model(String id, CapabilityRef capability, LogicalType output) {
        return ModelAvailability.newBuilder()
                .setModel(VersionedRef.newBuilder().setId(id).setVersion("v7")
                        .setSignatureSha256(ByteString.copyFrom(new byte[32])))
                .addCapabilityContracts(ModelCapabilityContract.newBuilder()
                        .setCapability(capability).setOutputType(output)
                        .setBindingContractSha256(ByteString.copyFromUtf8("b".repeat(32))))
                .setLimits(CapabilityLimits.newBuilder()
                        .setMaxBatchItems(16).setMaxInputTokens(8_192).setMaxOutputTokens(1_024)
                        .setMaxConcurrency(4).setMaxProviderItemsPerTask(10)
                        .setMaxProviderAttemptsPerTask(10).setMaxRequestBytes(1_048_576)
                        .setMaxResponseBytes(2_097_152).setMaxInputBytes(1_048_576).build())
                .build();
    }

    private static ModelSnapshot snapshot(ModelAvailability availability, String incarnation) {
        return new ModelSnapshot(availability.getModel().getId(), incarnation, 7,
                availability.getModel().getVersion(),
                HexFormat.of().formatHex(availability.getModel().getSignatureSha256().toByteArray()));
    }

    private static LogicalType varcharOutput() {
        return LogicalType.newBuilder().setCanonicalSql("VARCHAR")
                .setSubstraitType(Type.newBuilder().setString(Type.String.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_NULLABLE)))
                .build();
    }

    private static WorkerSelector selector(ModelAvailability model) {
        return new WorkerSelector() {
            @Override public org.pangrova.coordinator.worker.WorkerInfo select(String tenantId) {
                throw new UnsupportedOperationException();
            }

            @Override public StageResourceGrant computeResourceLimit(int parallelism, int concurrentStages,
                    org.pangrova.coordinator.worker.WorkerInfo selectedWorker) {
                throw new UnsupportedOperationException();
            }

            @Override public ModelAvailability resolveExactModel(String modelName, CapabilityRef capability,
                    UserIdentity user) {
                assertThat(modelName).isEqualTo(model.getModel().getId());
                assertThat(user).isEqualTo(USER);
                return model;
            }
        };
    }
}
