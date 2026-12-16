package org.pangrova.coordinator.query.execution.dispatch.dag;

import org.apache.calcite.jdbc.CalciteSchema;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.planner.analysis.GeneratedSynchronousInsertProof;
import org.pangrova.security.api.authorization.SynchronousGeneratedWrite;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import java.nio.file.Path;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.PartitionSpec;
import org.pangrova.connector.iceberg.IcebergConnector;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.coordinator.metadata.ConnectorWriteBindingFactory;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.types.value.TypedRow;
import org.pangrova.batch.api.page.Page;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.query.task.write.WriteAllocationIntent;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.CoverageReport;
import org.pangrova.protocol.v2.CompletionState;
import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal;
import org.apache.iceberg.data.IcebergGenerics;
import javax.sql.DataSource;
import java.util.LinkedHashMap;
import java.util.ArrayList;
import java.util.HexFormat;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.pangrova.planner.api.enums.AiInvocationOperation;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.coordinator.query.task.observation.SynchronousInsertObservation;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.CapabilityDescriptor;
import org.pangrova.protocol.v2.CapabilityKind;
import org.pangrova.protocol.v2.ExecutionPlacement;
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
                new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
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
            var receipt = originalReceipt(original, session, advertised);
            var observation = SynchronousInsertObservation.fromReceipt(original, session.queryId(), receipt);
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
            assertThat(observed.supportsWorker(synchronousWorker(advertised))).isTrue();
            assertThat(request.getOperatorBindingsList()).singleElement().satisfies(operator -> {
                assertThat(operator.getModel().getModel()).isEqualTo(advertised.getModel());
                assertThat(operator.getModel().getOutputType()).isEqualTo(VectorLogicalType.create(3));
                assertThat(operator.getExecutionPolicy().getIdempotencyKey()).isEqualTo(
                        session.queryId() + ":0:0:" + original.targets().get(0).invocationId());
                assertThat(operator.getExecutionPolicy().getDeadlineEpochMs()).isEqualTo(request.getDeadlineEpochMs());
            });
        }
    }

    private static WorkerInfo synchronousWorker(ModelAvailability advertised) {
        var capability = BuiltInCapabilityCatalog.aiEmbeddingPlanRef().toBuilder().setImplementationBuildId(
                org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers.NATIVE_BUILD_ID).build();
        var inventory = TestWorkerInfoBuilder.canonicalInventory().toBuilder();
        inventory.addCapabilities(CapabilityDescriptor.newBuilder().setRef(capability)
                .setKind(CapabilityKind.CAPABILITY_KIND_MODEL_INVOCATION)
                .setPlacement(ExecutionPlacement.EXECUTION_PLACEMENT_WORKER_LOCAL_GOVERNED_CALLBACK)
                .addExecutionModes(ExecutionMode.EXECUTION_MODE_BATCH).setRequiredPrivilege("AI_MODEL_USAGE"));
        var model = advertised.toBuilder().clearCapabilityContracts();
        advertised.getCapabilityContractsList().stream().filter(contract ->
                org.pangrova.protocol.capability.CapabilityIdentities.matches(capability, contract.getCapability()))
                .map(contract -> contract.toBuilder().setCapability(capability).build())
                .forEach(model::addCapabilityContracts);
        inventory.addModels(model);
        return new WorkerInfo("sync-fixture", "127.0.0.1", 8080, 8081, 8082, org.pangrova.scheduler.api.enums.HealthState.ACTIVE, org.pangrova.common.enums.MemoryPressure.NONE, 0, 0, Long.MAX_VALUE, Instant.now(), 1, "default", 2, "rack", List.of(), null, inventory.build(), 0, TestWorkerInfoBuilder.executionIdentity("sync-fixture"));
    }

    private static WriteAuthorizationReceipt originalReceipt(
            GeneratedSynchronousInsertProof original,
            QuerySession session, ModelAvailability advertised) {
        var deployment = advertised.getModel();
        var model = new DeferredAuthorizationScope.ModelSnapshot(deployment.getId(), "fixture-model", 1,
                deployment.getVersion(), HexFormat.of().formatHex(
                    deployment.getSignatureSha256().toByteArray()));
        var definition = new DeferredAuthorizationScope.DefinitionSnapshot(original.declaration(), List.of(model),
                Optional.of(new SynchronousGeneratedWrite(
                    original.forExecution(session.queryId()), new SynchronousGeneratedWrite.Qualification(
                            "a".repeat(64), "b".repeat(64),
                            Sha256Digests.sha256Hex(synchronousWorker(advertised).capabilityInventory().toByteArray()),
                            org.pangrova.connector.api.enums.ConnectorFormat.ICEBERG), Optional.empty())));
        var targetWrite = new DeferredAuthorizationScope.TablePermission(original.declaration().table(), Set.of(),
                Privilege.INSERT, AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty());
        var sourceRead = new DeferredAuthorizationScope.TablePermission(original.declaration().table(),
                Set.of("title"), Privilege.SELECT, AuthorizedReadMode.SECURITY_TRANSFORMED,
                new DeferredAuthorizationScope.PolicySnapshot(Optional.empty(), Map.of("title", Optional.empty())));
        return DeferredAuthorizationScopeCodec.encodeWriteReceipt(
                new DeferredAuthorizationScope(List.of(targetWrite, sourceRead), Optional.of(definition)));
    }

    /** Real SDK output and original journal; the TaskReport is a terminal wire fixture, not Velox execution. */
    @Test
    void exactSynchronousOutputReopensThroughTheOriginalJdbcJournal(@org.junit.jupiter.api.io.TempDir Path warehouse)
            throws Exception {
        verifySynchronousCommit(SharedPostgresContainer.migratedDataSource("sync_generated_receipt"), warehouse);
    }

    static void verifySynchronousCommit(DataSource db, Path warehouse) throws Exception {
        var configuration = new Configuration();
        configuration.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        try (var catalog = new HadoopCatalog(configuration, warehouse.toString())) {
            catalog.createNamespace(Namespace.of("schema"));
            var sdkSchema = new Schema(
                    Types.NestedField.required(1, "id",
                            Types.LongType.get()),
                    Types.NestedField.optional(2, "title",
                            Types.StringType.get()),
                    Types.NestedField.optional(3, "vector",
                            Types.ListType.ofOptional(4,
                                    Types.FloatType.get())));
            var properties = new LinkedHashMap<>(GeneratedColumnMetadataCodec.encode(syncDefinitions()));
            properties.put("pangrova.vector.dimension.vector", "3");
            var table = catalog.createTable(TableIdentifier.of("schema", "documents"),
                    sdkSchema, PartitionSpec.unpartitioned(), properties);
            var connector = new IcebergConnector("catalog", catalog);
            var session = new QuerySession("sync-original-write", Map.of(), USER, "tenant-1", Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            var sdkSession = SessionContextConverter.toConnectorSession(
                    session, "catalog", "schema");
            var metadata = connector.getMetadata(sdkSession);
            var handle = metadata.getTableHandle(sdkSession, new SchemaTableName("schema", "documents"));
            var output = (IcebergOutputTableHandle)
                    metadata.beginInsert(sdkSession, handle);
            var descriptor = new CatalogDescriptor("catalog",
                    CatalogType.CONNECTOR, "iceberg",
                    CatalogState.ACTIVE, Map.of("warehouse", warehouse.toString()),
                    "", Set.of("tenant-1"), "sync-sdk-catalog", 1L);
            var catalogHandle = new ConnectorCatalogHandle(descriptor, connector);
            var allocation = ConnectorWriteBindingFactory.create(
                    catalogHandle, output);
            var write = new WriteConfig("catalog.schema.documents", "INSERT", List.of(), "parquet", 0,
                    Base64.getEncoder().encodeToString(allocation.toByteArray()));
            var compiler = synchronousCompiler(metadata.getTableMetadata(sdkSession, handle));
            var planned = compiler.compileToPlannedQuery("INSERT INTO documents (id, title) VALUES (1, 'one')");
            var original = planned.observeWriteInput(compiler).synchronousInsert().orElseThrow();
            var advertised = model(limits(5, 10, 0, 0, 2)).toBuilder()
                    .addCapabilityContracts(ModelCapabilityContract.newBuilder()
                            .setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef())
                            .setOutputType(VectorLogicalType.create(3))
                            .setBindingContractSha256(ByteString.copyFromUtf8("e".repeat(32))))
                    .build();
            var receipt = originalReceipt(original, session, advertised);
            var observation = SynchronousInsertObservation.fromReceipt(original, session.queryId(), receipt);
            var scope = new QueryExecutionScope(new StageExecutionContext.Live(session), Map.of(), null, List.of(),
                    write, List.of(), Optional.empty(), Optional.empty());
            var binder = new DAGStagePlanBinder(new RetrievalGenerationResolver(null), null);
            var dag = StageDAG.fromFragmentedPlan(compiler.fragmentQueryForCluster(planned, 8, ignored -> 4, true));
            SynchronousInsertStage.requireTopology(observation, dag, scope);
            var node = dag.stages().get(0);
            var stage = node.stagePlan().requireLiveFragment();
            var compiled = stage.compileStagePlan(compiler, planned.columnNames());
            var fetched = new StageSplitFetcher.FetchedSplits(List.of(), stage.prepareSplitSources(), false);
            var bound = binder.bind(new DAGStagePlanBinder.Input(compiled, node, fetched, scope, session,
                    selector(advertised), true));
            var observed = SynchronousInsertStage.capture(observation, session.queryId(), compiled, bound);
            var grant = StageResourceGrant.newBuilder().setGrantId("fixture").setNativeMemoryBytes(64 * 1024 * 1024)
                    .setCpuSlots(1).build();
            var request = TaskRequestFactory.buildDmlWriteRequest(new TaskRequestFactory.DmlWriteTask(session,
                    new TaskRequestFactory.FrozenStagePlan(bound.planBytes()), grant, List.of(),
                    bound.operatorBindings(), List.of(), write, 30, TaskAttemptDescriptor.of(1, 0))).taskRequest();
            observed.requireTask(request);
            assertThat(observed.supportsWorker(synchronousWorker(advertised))).isTrue();

            // The real SDK emits the actual physical manifest. The terminal wire shape is a local test fixture.
            var vector = List.of(0.25f, -0.5f, 0.75f);
            byte[] manifest;
            try (var sink = connector.getPageSinkProvider().createPageSink(
                    ConnectorTransactionHandle.empty(), sdkSession, output)) {
                var row = TypedRow.builder().putLong("id", 1)
                        .putString("title", "one").putRaw("vector", vector).build();
                sink.appendPage(new Page(List.of("id", "title", "vector"), List.of(row)));
                manifest = sink.finishWithMetadata();
            }
            assertThat(manifest).isNotEmpty();
            var tracker = new NativeWriteCommitTracker();
            tracker.registerWriteContext(session.queryId(), "catalog", output, sdkSession, allocation.toByteArray(),
                    receipt, new WriteAllocationIntent("INSERT", Map.of()),
                    null, null);
            var report = TaskReport.newBuilder().setAttempt(request.getAttempt())
                    .setState(TaskState.TASK_STATE_FINISHED)
                    .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                    .setExecutionDrainState(ExecutionDrainState
                            .EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                    .setCoverage(CoverageReport.newBuilder().setCompletionState(
                            CompletionState.COMPLETION_STATE_COMPLETE))
                    .setNativeTaskStats(NativeTaskStats.newBuilder())
                    .setOutputManifestChecksum(ProtocolChecksums.sha256(manifest))
                    .build();
            var status = TaskStatusReport.fromAttempt(request.getAttempt(),
                    "WRITE", "fixture", "FINISHED", report.getNativeTaskStats(), null, null,
                    1, 1_000L, report.toByteArray());
            assertThat(tracker.addSynchronousCommitFragment(session.queryId(), request, status, manifest)).isTrue();
            assertThat(tracker.addSynchronousCommitFragment(session.queryId(), request, status, manifest)).isTrue();
            var state = tracker.peekWriteState(session.queryId());
            var completed = state.commitAuthorizationReceipt();
            assertThat(DeferredAuthorizationScopeCodec.synchronousWrite(completed).orElseThrow().completion())
                    .isPresent();
            assertThat(state.fragments()).hasSize(1);
            var fingerprint = WriteCommitFingerprint.compute(
                    new WriteCommitFingerprint.Intent(
                            session.queryId(), session.tenantId(), "catalog", "schema.documents", "INSERT",
                            output.baseSnapshotId(), allocation.toByteArray(), USER.principal(), completed, null, null),
                    state.fragments());
            var pending = new WriteCommitEntry(session.queryId(),
                    "catalog", "schema.documents", WriteCommitState.PENDING,
                    1_000L, state.fragments(), "INSERT", fingerprint, session.tenantId(), USER.principal(), completed,
                    output.baseSnapshotId(), allocation.toByteArray(), fingerprint, null, null, 0, null, null, null);
            var jdbc = new JdbcWriteCommitJournal(db);
            var memory = new InMemoryWriteCommitJournal();
            for (var journal : List.of(jdbc, memory)) {
                journal.recordIntent(pending);
                assertThat(journal.getEntry(session.queryId()).orElseThrow().authorizationReceipt()).isEqualTo(completed);
            }
            metadata.finishDistributedWrite(sdkSession, output, pending.fragments(), pending.commitContext());
            table.refresh();
            long committedSnapshot = table.currentSnapshot().snapshotId();
            metadata.finishDistributedWrite(sdkSession, output, pending.fragments(), pending.commitContext());
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(committedSnapshot);
            try (var rows = IcebergGenerics.read(table).build()) {
                var values = new ArrayList<Object>();
                rows.forEach(row -> values.add(row.getField("vector")));
                assertThat(values).containsExactly(vector);
            }
            for (var journal : List.of(jdbc, memory)) {
                journal.markCommitted(session.queryId());
                journal.acknowledgeSynchronousGeneratedWrite(fingerprint);
                assertThat(journal.isDeferredWorkAcknowledged(fingerprint)).isTrue();
                journal.purge(session.queryId());
                assertThat(journal.getReceipt(session.queryId())).isPresent();
            }
            assertThat(new JdbcWriteCommitJournal(db)
                    .getReceipt(session.queryId())).isPresent();
        }
    }

    private static SqlCompiler synchronousCompiler() {
        var columns = List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
                new ConnectorTableMetadata.Column("title", PangrovaType.VARCHAR),
                new ConnectorTableMetadata.Column("vector", PangrovaType.VECTOR, OptionalInt.of(3),
                        new VectorType(3, VectorElementType.FLOAT)));
        return synchronousCompiler(new ConnectorTableMetadata(new SchemaTableName("schema", "documents"),
                List.of("id", "title", "vector"), columns, GeneratedColumnMetadataCodec.encode(syncDefinitions())));
    }

    private static GeneratedColumnSet syncDefinitions() {
        return GeneratedColumnSet.newBuilder().setSchemaVersion(GeneratedColumnMetadataCodec.SCHEMA_VERSION)
                .addDefinitions(GeneratedColumnDefinition.newBuilder().setTargetColumn("vector")
                        .setCapability(BuiltInCapabilityCatalog.aiEmbeddingPlanRef()).setLogicalModelName("catalog.chat")
                        .addSourceColumns("title").setExecutionMode(ExecutionMode.EXECUTION_MODE_SYNC)
                        .setOutputType(VectorLogicalType.create(3))).build();
    }

    private static SqlCompiler synchronousCompiler(ConnectorTableMetadata actual) {
        var root = CalciteSchema.createRootSchema(false);
        var schema = root.add("catalog", new AbstractSchema()).add("schema", new AbstractSchema());
        schema.add("documents", declared(actual));
        schema.add("source_rows", declared(new ConnectorTableMetadata(new SchemaTableName("schema", "source_rows"),
                List.of("id", "title"), actual.typedColumns().subList(0, 2), Map.of())));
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
                .setMaxInputBytes(1_048_576)
                .setMaxInputTokens(inputTokens)
                .setMaxOutputTokens(outputTokens)
                .setMaxMediaBytes(mediaBytes)
                .setMaxConcurrency(concurrency)
                .build();
    }
}
