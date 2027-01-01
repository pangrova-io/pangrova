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
import org.pangrova.ai.api.model.AiModelKind;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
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
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.CapabilityLimits;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.ModelAvailability;
import org.pangrova.protocol.v2.ModelCapabilityContract;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.VersionedRef;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Production exports freeze only the exact model identity its own owners resolve. */
class FeatureExportModelBindingProductionTest {
    private static final QualifiedTableName TABLE = new QualifiedTableName("lake", "raw", "source");
    private static final String SOURCE = TABLE.toString();
    private static final UserIdentity USER = new UserIdentity("ai-user", Set.of(), Map.of(), Instant.EPOCH);
    private static final Instant DEADLINE = Instant.EPOCH.plusSeconds(60);
    private static final FeatureExportBindingResolver.Scope SCOPE =
            new FeatureExportBindingResolver.Scope("tenant-a", USER, DEADLINE);
    private static final String PREFIX = "feature-view/lake/raw/view/v1";

    @Test
    void embeddingExportFreezesTheResolvedRegistryIdentityAndVectorResultColumn() {
        var hint = new AiInvocationPlanHint("ai-embed-0", "ai_embed", "catalog.embed",
                AiInvocationOperation.EMBEDDING, false);
        var graph = graph(List.of(), List.of(hint), List.of(new ResultColumnModel(0, "catalog.embed")),
                plan());
        var availability = model("catalog.embed", BuiltInCapabilityCatalog.aiEmbeddingPlanRef(),
                VectorLogicalType.create(3));
        var snapshot = snapshot(availability, "catalog-incarnation-1");
        var resolver = new FeatureExportBindingResolver(selector(availability),
                identity(snapshot, AiModelKind.EMBEDDING));

        var bindings = resolver.resolve(graph, SCOPE, PREFIX);
        assertThat(bindings.models()).containsExactly(snapshot);
        assertThat(bindings.stages()).containsOnlyKeys(0);
        assertThat(bindings.stages().get(0).resultColumnTypes()).singleElement().satisfies(column -> {
            assertThat(column.getColumnIndex()).isZero();
            assertThat(VectorLogicalType.requireDimension(column.getLogicalType())).isEqualTo(3);
        });

        FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE), false,
                bindings.stages(), bindings.models());
        var prepared = FeatureExportStageGraph.prepare(graph, "model-job", Map.of(SOURCE, List.of(split())),
                sink(graph), 1, Optional.empty(), Optional.empty(), 0, Optional.empty(),
                bindings.stages(), bindings.models());
        assertThat(prepared.graph().modelSnapshots()).containsExactly(snapshot);
        var frozen = org.pangrova.generation.execution.template.GenerationStageTemplateCodec.read(
                prepared.graph().requireStage(0), prepared.graph().modelSnapshots());
        assertThat(frozen.operatorBindings()).filteredOn(OperatorBinding::hasModel).singleElement()
                .satisfies(operator -> {
                    assertThat(operator.getPlanNodeId()).isEqualTo("ai-embed-0");
                    assertThat(operator.getModel().getModel().getId()).isEqualTo("catalog.embed");
                    assertThat(operator.getModel().getModel().getVersion()).isEqualTo("v7");
                });
        assertThat(frozen.resultColumnTypes()).hasSize(1);
    }

    @Test
    void staleForeignAndRevokedModelIdentitiesStayFailClosed() {
        var hint = new AiInvocationPlanHint("ai-invoke-0", "ai_complete", "catalog.chat",
                AiInvocationOperation.TEXT_GENERATION, false);
        var graph = graph(List.of(), List.of(hint), List.of(), plan());
        var availability = model("catalog.chat", BuiltInCapabilityCatalog.aiTextGenerationPlanRef(), varchar());
        var current = snapshot(availability, "catalog-incarnation-1");

        var stale = new ModelSnapshot("catalog.chat", "catalog-incarnation-1", 6, "v6", "e".repeat(64));
        assertThatThrownBy(() -> resolver(availability, stale).resolve(graph, SCOPE, PREFIX))
                .hasMessageContaining("differs from its bound deployment");
        var foreign = new ModelSnapshot("catalog.other", "catalog-incarnation-1", 7, "v7",
                current.signature());
        assertThatThrownBy(() -> resolver(availability, foreign).resolve(graph, SCOPE, PREFIX))
                .hasMessageContaining("differs from its bound deployment");

        var revoked = new FeatureExportBindingResolver(selector(availability),
                (tenant, user, kind, name, deadline) -> {
                    assertThat(kind).isEqualTo(AiModelKind.AI_COMPLETE);
                    throw new AuthorizationDeniedException("Export model requires USAGE_MODEL");
                });
        assertThatThrownBy(() -> revoked.resolve(graph, SCOPE, PREFIX))
                .isInstanceOf(AuthorizationDeniedException.class);

        // No model identity owner assembled: the graph gate itself stays fail-closed.
        assertThatThrownBy(() -> FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE), false,
                FeatureExportBindings.NONE.stages(), FeatureExportBindings.NONE.models()))
                .hasMessageContaining("actual frozen current model bindings");
    }

    @Test
    void multimodalExportRequiresItsExactRegisteredKindAndMediaContract() {
        var hint = new AiInvocationPlanHint("ai-multimodal-0", "ai_multimodal", "catalog.vision",
                AiInvocationOperation.MULTIMODAL_GENERATION, true);
        var graph = graph(List.of(), List.of(hint), List.of(), plan());
        var availability = model("catalog.vision",
                BuiltInCapabilityCatalog.aiMultimodalGenerationPlanRef(), varchar());
        var snapshot = snapshot(availability, "vision-incarnation-1");
        var resolver = new FeatureExportBindingResolver(selector(availability),
                identity(snapshot, AiModelKind.MULTIMODAL));
        var bindings = resolver.resolve(graph, SCOPE, PREFIX);
        assertThat(bindings.models()).containsExactly(snapshot);
        assertThat(bindings.stages()).containsOnlyKeys(0);
        FeatureExportStageGraph.requireAdmitted(graph, Set.of(SOURCE), false,
                bindings.stages(), bindings.models());

        var wrongKind = new FeatureExportBindingResolver(selector(availability),
                (tenant, user, kind, name, deadline) -> {
                    assertThat(kind).isEqualTo(AiModelKind.MULTIMODAL);
                    throw new IllegalArgumentException("Export model kind does not match registration");
                });
        assertThatThrownBy(() -> wrongKind.resolve(graph, SCOPE, PREFIX))
                .hasMessageContaining("kind does not match registration");
    }

    @Test
    void approximateRetrievalExportRequiresItsFrozenPublishedGeneration() {
        var hint = new RetrievalTopKPlanHint(RetrievalKind.VECTOR, SOURCE, 0, 5,
                RetrievalScoreDirection.HIGHER_IS_BETTER, List.of(0), schema("label", "score").toByteArray());
        var graph = graph(List.of(hint), List.of(), List.of(), plan());
        var availability = model("catalog.embed", BuiltInCapabilityCatalog.aiEmbeddingPlanRef(),
                VectorLogicalType.create(3));
        var resolver = new FeatureExportBindingResolver(selector(availability),
                identity(snapshot(availability, "catalog-incarnation-1"), AiModelKind.EMBEDDING));
        assertThatThrownBy(() -> resolver.resolve(graph, SCOPE, PREFIX))
                .hasMessageContaining("exact published generation intent");
    }

    @Test
    void datasetFallbackKeepsTheModelOwnerOnlyWhenOneIsInstalled() {
        var availability = model("catalog.chat", BuiltInCapabilityCatalog.aiTextGenerationPlanRef(), varchar());
        assertThat(TrainingDatasetStatementService.modelBindings(selector(availability), null)).isEmpty();
        assertThat(TrainingDatasetStatementService.modelBindings(selector(availability),
                identity(snapshot(availability, "catalog-incarnation-1"), AiModelKind.AI_COMPLETE))).isPresent();
        assertThatThrownBy(() -> TrainingDatasetStatementService.modelBindings(null,
                identity(snapshot(availability, "catalog-incarnation-1"), AiModelKind.AI_COMPLETE)))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void plainExportGraphResolvesNoBindingAndNeverConsultsTheModelRegistry() {
        var graph = graph(List.of(), List.of(), List.of(), plan());
        var resolver = new FeatureExportBindingResolver(selector(
                model("catalog.chat", BuiltInCapabilityCatalog.aiTextGenerationPlanRef(), varchar())),
                (tenant, user, kind, name, deadline) -> {
                    throw new AssertionError("A plain export must not read a model identity");
                });
        assertThat(resolver.resolve(graph, SCOPE, PREFIX)).isEqualTo(FeatureExportBindings.NONE);
    }

    private static FeatureExportBindingResolver resolver(ModelAvailability availability, ModelSnapshot snapshot) {
        return new FeatureExportBindingResolver(selector(availability), identity(snapshot, AiModelKind.AI_COMPLETE));
    }

    private static FeatureExportModelIdentity identity(ModelSnapshot snapshot, AiModelKind expectedKind) {
        return (tenant, user, kind, name, deadline) -> {
            assertThat(tenant).isEqualTo(SCOPE.tenantId());
            assertThat(user).isEqualTo(USER);
            assertThat(kind).isEqualTo(expectedKind);
            assertThat(deadline).isEqualTo(DEADLINE);
            return snapshot;
        };
    }

    private static AuthorizedStageGraph graph(List<RetrievalTopKPlanHint> retrieval,
            List<AiInvocationPlanHint> ai, List<ResultColumnModel> resultModels, byte[] plan) {
        var descriptor = new SplitSourceDescriptor(PlanningRelationAuthority.physical(TABLE), Constraint.EMPTY,
                List.of("label"), Optional.empty());
        var stage = new AuthorizedStageGraph.SerializedStage(0, 1, "OUTPUT",
                new SerializedPlanFragment(plan, retrieval, ai), List.of(descriptor), List.of("label"),
                resultModels, List.of(), 0, 0);
        return new AuthorizedStageGraph(StageTerminalPurpose.RELATIONAL_EXPORT, List.of(stage), List.of());
    }

    private static byte[] plan() {
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(NamedStruct.newBuilder()
                .addNames("label").setStruct(Type.Struct.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                                .setNullability(Type.Nullability.NULLABILITY_NULLABLE))))
                .build()).setNamedTable(ReadRel.NamedTable.newBuilder()
                        .addAllNames(List.of("lake", "raw", "source")))).build();
        return Plan.newBuilder().addRelations(PlanRel.newBuilder()
                .setRoot(RelRoot.newBuilder().setInput(read).addNames("label"))).build().toByteArray();
    }

    private static NamedStruct schema(String... names) {
        var builder = NamedStruct.newBuilder().setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED));
        for (int i = 0; i < names.length; i++) {
            builder.addNames(names[i]);
            builder.getStructBuilder().addTypes(i == 0
                    ? Type.newBuilder().setI64(Type.I64.newBuilder()
                            .setNullability(Type.Nullability.NULLABILITY_NULLABLE))
                    : Type.newBuilder().setFp64(Type.FP64.newBuilder()
                            .setNullability(Type.Nullability.NULLABILITY_NULLABLE)));
        }
        return builder.build();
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
                        .setMaxResponseBytes(2_097_152).setMaxInputBytes(1_048_576).setMaxMediaBytes(4_096).build())
                .build();
    }

    private static ModelSnapshot snapshot(ModelAvailability availability, String incarnation) {
        return new ModelSnapshot(availability.getModel().getId(), incarnation, 7,
                availability.getModel().getVersion(),
                HexFormat.of().formatHex(availability.getModel().getSignatureSha256().toByteArray()));
    }

    private static LogicalType varchar() {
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
