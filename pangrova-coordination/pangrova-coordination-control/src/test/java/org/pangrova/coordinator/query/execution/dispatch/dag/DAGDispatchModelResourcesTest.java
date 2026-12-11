package org.pangrova.coordinator.query.execution.dispatch.dag;

import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.pangrova.planner.api.enums.AiInvocationOperation;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.execution.SynchronousInsertObservation;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.DAGStagePlanBinder;
import org.pangrova.coordinator.query.execution.dispatch.dag.binding.StageSplitFetcher;
import org.pangrova.coordinator.query.execution.dispatch.dag.retrieval.RetrievalGenerationResolver;
import org.pangrova.coordinator.query.stage.StageDAG;
import org.pangrova.execution.authority.StageExecutionContext;
import org.pangrova.execution.context.TaskRequestFactory;
import org.pangrova.execution.stage.QueryExecutionScope;
import org.pangrova.generation.codec.column.GeneratedColumnMetadataCodec;
import org.pangrova.planner.analysis.PangrovaPlanner;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.planner.substrait.SubstraitConverter;
import org.pangrova.planner.substrait.SubstraitPlanSerializer;
import org.pangrova.planner.type.ConnectorColumnTypeMapper;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.rest.config.WriteConfig;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.GeneratedColumnDefinition;
import org.pangrova.protocol.v2.GeneratedColumnSet;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.types.VectorType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.enums.VectorElementType;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;

import org.pangrova.coordinator.query.execution.dispatch.dag.binding.AiInvocationOperatorBinder;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.planner.api.invocation.AiInvocationPlanHint;
import org.pangrova.planner.api.fragment.SerializedPlanFragment;
import org.pangrova.protocol.v2.CapabilityLimits;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.ModelAvailability;
import org.pangrova.protocol.v2.ModelCapabilityContract;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.VersionedRef;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Base64;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DAGDispatchModelResourcesTest {

    private static final UserIdentity USER = new UserIdentity(
            "ai-user", Set.of("ai_users"), null, Instant.EPOCH);

    @Test
    void appendsExactModelAndBoundedProviderResources() {
        ModelAvailability model = model(limits(5, 10, 6, 0, 2));
        OperatorBinding bound = AiInvocationOperatorBinder.bindQuery(
                fragment(AiInvocationOperation.TEXT_GENERATION, false)
                        .aiInvocationHints().get(0),
                selector(model), USER);

        assertThat(bound).satisfies(operator -> {
            assertThat(operator.getPlanNodeId()).isEqualTo("ai-invoke-0");
            assertThat(operator.getModel().getModel()).isEqualTo(model.getModel());
            assertThat(operator.getModel().getOutputType()).isEqualTo(varcharOutput());
            assertThat(operator.getResources().getProviderItems()).isEqualTo(5);
            assertThat(operator.getResources().getProviderConcurrency()).isEqualTo(2);
            assertThat(operator.getResources().getProviderAttempts()).isEqualTo(5);
            assertThat(operator.getResources().getProviderRequestBytes()).isEqualTo(5 * 1_048_576L);
            assertThat(operator.getResources().getProviderResponseBytes()).isEqualTo(5 * 2_097_152L);
            assertThat(operator.getModel().getRequestLimits().getMaxInputTokens()).isEqualTo(10);
            assertThat(operator.getModel().getRequestLimits().getMaxOutputTokens()).isEqualTo(6);
            assertThat(operator.getResources().getMediaBytes()).isZero();
            assertThat(operator.hasReusePolicy()).isFalse();
        });
    }

    @Test
    void requiresOperationSpecificGenerationAndMediaLimits() {
        assertThatThrownBy(() -> AiInvocationOperatorBinder.bindQuery(
                fragment(AiInvocationOperation.TEXT_GENERATION, false)
                        .aiInvocationHints().get(0),
                selector(model(limits(5, 10, 0, 0, 2))), USER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("output-token");

        assertThatThrownBy(() -> AiInvocationOperatorBinder.bindQuery(
                fragment(AiInvocationOperation.MULTIMODAL_GENERATION, true)
                        .aiInvocationHints().get(0),
                selector(model(limits(5, 10, 6, 0, 2))), USER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("media-byte");
    }

    @Test
    void synchronousInsertKeepsItsActualGeneratedOutputAndResolvedModelInTheOrdinaryNativeRequest() {
        var advertised = model(limits(5, 10, 0, 0, 2)).toBuilder()
                .addCapabilityContracts(ModelCapabilityContract.newBuilder()
                        .setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                        .setOutputType(VectorLogicalType.create(3))
                        .setBindingContractSha256(ByteString.copyFromUtf8("e".repeat(32))))
                .build();
        var selector = selector(advertised);
        var compiler = synchronousCompiler();
        var session = new QuerySession("generated-write", Map.of(), USER, "tenant-1", Optional.empty(),
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture());
        var output = WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder()).build();
        var write = new WriteConfig("catalog.schema.documents", "INSERT", List.of(), "parquet", 0,
                Base64.getEncoder().encodeToString(output.toByteArray()));
        var scope = new QueryExecutionScope(new StageExecutionContext.Live(session), Map.of(), null, List.of(),
                write, List.of(), Optional.empty(), Optional.empty());
        var binder = new DAGStagePlanBinder(new RetrievalGenerationResolver(null), null);
        for (String sql : List.of("INSERT INTO documents (id, title) VALUES (1, 'one')",
                "INSERT INTO documents (id, title) SELECT id, title FROM source_rows")) {
            var planned = compiler.compileToPlannedQuery(sql);
            var original = planned.observeWriteInput(compiler).synchronousInsert().orElseThrow();
            var deployment = advertised.getModel();
            var model = new DeferredAuthorizationScope.ModelSnapshot(deployment.getId(), "fixture-model", 1,
                    deployment.getVersion(), java.util.HexFormat.of().formatHex(
                            deployment.getSignatureSha256().toByteArray()));
            var definition = new DeferredAuthorizationScope.DefinitionSnapshot(original.declaration(), List.of(model));
            var targetWrite = new DeferredAuthorizationScope.TablePermission(original.declaration().table(), Set.of(),
                    Privilege.INSERT, AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty());
            var sourceRead = new DeferredAuthorizationScope.TablePermission(original.declaration().table(),
                    Set.of("title"), Privilege.SELECT, AuthorizedReadMode.SECURITY_TRANSFORMED,
                    new DeferredAuthorizationScope.PolicySnapshot(Optional.empty(), Map.of("title", Optional.empty())));
            var receipt = DeferredAuthorizationScopeCodec.encodeWriteReceipt(
                    new DeferredAuthorizationScope(List.of(targetWrite, sourceRead), Optional.of(definition)));
            var observation = SynchronousInsertObservation.fromReceipt(original, receipt);
            var dag = StageDAG.fromFragmentedPlan(compiler.fragmentQueryForCluster(planned, 8, ignored -> 4, true));
            SynchronousInsertStage.requireTopology(observation, dag, scope);
            var node = dag.stages().get(0);
            var stage = node.stagePlan().requireLiveFragment();
            var compiled = stage.compileStagePlan(compiler, planned.columnNames());
            var fetched = new StageSplitFetcher.FetchedSplits(List.of(), stage.prepareSplitSources(), false);
            var bound = binder.bind(new DAGStagePlanBinder.Input(compiled, node, fetched, scope, session,
                    selector, true));
            var observed = SynchronousInsertStage.capture(observation, session.queryId(), compiled, bound);
            var grant = StageResourceGrant.newBuilder().setGrantId("test").setNativeMemoryBytes(64 * 1024 * 1024)
                    .setCpuSlots(1).build();
            var request = TaskRequestFactory.buildDmlWriteRequest(new TaskRequestFactory.DmlWriteTask(session,
                    new TaskRequestFactory.FrozenStagePlan(bound.planBytes()), grant, List.of(),
                    bound.operatorBindings(), List.of(), write, 30, TaskAttemptDescriptor.of(1, 0))).taskRequest();
            observed.requireTask(request);
            assertThat(request.getOperatorBindingsList()).singleElement().satisfies(operator -> {
                assertThat(operator.getModel().getModel()).isEqualTo(advertised.getModel());
                assertThat(operator.getModel().getOutputType()).isEqualTo(VectorLogicalType.create(3));
                assertThat(operator.getExecutionPolicy().getIdempotencyKey()).isEqualTo(
                        session.queryId() + ":0:0:" + original.targets().get(0).invocationId());
                assertThat(operator.getExecutionPolicy().getDeadlineEpochMs()).isEqualTo(request.getDeadlineEpochMs());
            });
        }
    }

    private static SqlCompiler synchronousCompiler() {
        var root = CalciteSchema.createRootSchema(false);
        var schema = root.add("catalog", new AbstractSchema()).add("schema", new AbstractSchema());
        var columns = List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
                new ConnectorTableMetadata.Column("title", PangrovaType.VARCHAR),
                new ConnectorTableMetadata.Column("vector", PangrovaType.VECTOR, OptionalInt.of(3),
                        new VectorType(3, VectorElementType.FLOAT)));
        var definitions = GeneratedColumnSet.newBuilder().setSchemaVersion(GeneratedColumnMetadataCodec.SCHEMA_VERSION)
                .addDefinitions(GeneratedColumnDefinition.newBuilder().setTargetColumn("vector")
                        .setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef()).setLogicalModelName("catalog.chat")
                        .addSourceColumns("title").setExecutionMode(ExecutionMode.EXECUTION_MODE_SYNC)
                        .setOutputType(VectorLogicalType.create(3))).build();
        schema.add("documents", declared(new ConnectorTableMetadata(new SchemaTableName("schema", "documents"),
                List.of("id", "title", "vector"), columns, GeneratedColumnMetadataCodec.encode(definitions))));
        schema.add("source_rows", declared(new ConnectorTableMetadata(new SchemaTableName("schema", "source_rows"),
                List.of("id", "title"), columns.subList(0, 2), Map.of())));
        return new SqlCompiler(new PangrovaPlanner(root, List.of("catalog", "schema")), new SubstraitConverter(),
                new SubstraitPlanSerializer());
    }

    private static AbstractTable declared(ConnectorTableMetadata metadata) {
        return new AbstractTable() {
            @Override public RelDataType getRowType(RelDataTypeFactory factory) {
                return ConnectorColumnTypeMapper.rowType(metadata.typedColumns(), factory);
            }
            @Override public <T> T unwrap(Class<T> type) {
                return type.isInstance(metadata) ? type.cast(metadata) : super.unwrap(type);
            }
        };
    }

    private static SerializedPlanFragment fragment(
            AiInvocationOperation operation, boolean media) {
        return new SerializedPlanFragment(
                new byte[] {1},
                List.of(),
                List.of(new AiInvocationPlanHint(
                        "ai-invoke-0", "ai_complete", "catalog.chat",
                        operation, media)));
    }

    private static WorkerSelector selector(ModelAvailability model) {
        return new WorkerSelector() {
            @Override
            public WorkerInfo select(String tenantId) {
                throw new UnsupportedOperationException();
            }

            @Override
            public StageResourceGrant computeResourceLimit(
                    int parallelism, int concurrentStages, WorkerInfo selectedWorker) {
                throw new UnsupportedOperationException();
            }

            @Override
            public ModelAvailability resolveExactModel(
                    String modelName,
                    CapabilityRef capability,
                    UserIdentity user) {
                assertThat(modelName).isEqualTo("catalog.chat");
                assertThat(user).isEqualTo(USER);
                return model;
            }
        };
    }

    private static ModelAvailability model(CapabilityLimits limits) {
        return ModelAvailability.newBuilder()
                .setModel(VersionedRef.newBuilder()
                        .setId("catalog.chat")
                        .setVersion("v7")
                        .setSignatureSha256(ByteString.copyFrom(new byte[32])))
                .addCapabilityContracts(ModelCapabilityContract.newBuilder()
                        .setCapability(org.pangrova.protocol.capability.BuiltInCapabilityCatalog
                                .aiTextGenerationPlanRef())
                        .setOutputType(varcharOutput())
                        .setBindingContractSha256(ByteString.copyFromUtf8("b".repeat(32))))
                .addCapabilityContracts(ModelCapabilityContract.newBuilder()
                        .setCapability(org.pangrova.protocol.capability.BuiltInCapabilityCatalog
                                .aiMultimodalGenerationPlanRef())
                        .setOutputType(varcharOutput())
                        .setBindingContractSha256(ByteString.copyFromUtf8("b".repeat(32))))
                .setLimits(limits)
                .build();
    }

    private static LogicalType varcharOutput() {
        return LogicalType.newBuilder()
                .setCanonicalSql("VARCHAR")
                .setSubstraitType(io.substrait.proto.Type.newBuilder()
                        .setString(io.substrait.proto.Type.String.newBuilder()
                                .setNullability(io.substrait.proto.Type.Nullability
                                        .NULLABILITY_NULLABLE)))
                .build();
    }

    private static CapabilityLimits limits(
            long invocations,
            long inputTokens,
            long outputTokens,
            long mediaBytes,
            int concurrency) {
        return CapabilityLimits.newBuilder()
                .setMaxBatchItems(16)
                .setMaxProviderItemsPerTask(invocations)
                                .setMaxProviderAttemptsPerTask(invocations)
                                .setMaxRequestBytes(1_048_576)
                                .setMaxResponseBytes(2_097_152)
                .setMaxInputTokens(inputTokens)
                .setMaxOutputTokens(outputTokens)
                .setMaxMediaBytes(mediaBytes)
                .setMaxConcurrency(concurrency)
                .build();
    }
}
