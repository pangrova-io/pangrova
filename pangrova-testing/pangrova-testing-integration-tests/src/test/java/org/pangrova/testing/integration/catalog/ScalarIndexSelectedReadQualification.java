package org.pangrova.testing.integration.catalog;

import io.substrait.proto.Expression;
import io.substrait.proto.FilterRel;
import io.substrait.proto.FunctionArgument;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import io.substrait.proto.SimpleExtensionDeclaration;
import io.substrait.proto.SimpleExtensionURN;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.coordinator.metadata.ScalarIndexNativeAcceptanceProbe;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.coordinator.query.task.write.WriteCommitFencer;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.function.declaration.FunctionBindingDeclarations;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.substrait.SubstraitRelationLayout;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.FunctionKind;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.worker.catalog.NativeScalarReadTaskQualification;
import org.pangrova.worker.enums.TaskState;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.WorkerIncarnationControlFixture;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Actual original retained exact snapshot → private scalar read plan → admitted Native task → Flight owner. */
final class ScalarIndexSelectedReadQualification {
    private static final long MIB = 1024 * 1024;

    private ScalarIndexSelectedReadQualification() {}

    record ReadOwner(JdbcExecutionAnchorStore anchors, ExecutionAnchor anchor) {}

    static void verify(ActualNativeTaskFixture runtime, TaskManager tasks, JdbcWorkerRegistry registry,
            JdbcManagedSourceCatalog catalog, CatalogDescriptor descriptor, SourceSnapshot accepted, int fieldId,
            ReadOwner readOwner, String secret, List<Integer> rows) throws Exception {
        var anchors = readOwner.anchors();
        var owner = readOwner.anchor();
        var query = new TestConnectorQuery(owner.executionId(), "alice", "tenant", Map.of());
        var pin = new SnapshotPinOwner("scalar-read:" + owner.executionId(), 0, UUID.randomUUID().toString());
        var key = accepted.table().key();
        var identity = SourceRetentionIdentity.from(accepted.reference());
        var held = catalog.pinRetainedSnapshot(key, identity, pin);
        assertThat(SourceRetentionIdentity.from(held.reference())).isEqualTo(identity);

        var discovery = new WorkerManager(Duration.ofMinutes(2).toMillis(),
                Duration.ofMinutes(5).toMillis(), registry);
        discovery.loadFromRegistry();
        var worker = discovery.getActiveWorkers().stream().filter(candidate ->
                candidate.workerExecutionIdentity().toProto().equals(tasks.workerExecutionIdentity().toProto()))
                .findFirst().orElseThrow();
        var fence = new WriteCommitFencer() {
            @Override public ExecutionAnchor currentAnchor(String executionId) {
                return anchors.current(executionId).orElseThrow();
            }

            @Override public boolean isCurrent(String executionId, long fencingToken) {
                return anchors.current(executionId).filter(current -> current.fencingToken() == fencingToken
                        && current.equals(owner)).isPresent();
            }
        };
        var dependencies = new WorkerNativeDatasetControl.Dependencies(discovery::getActiveWorkers,
                () -> { throw new IllegalStateException("Read does not own a write journal"); }, () -> fence, () -> 1L);
        runtime.executor().setScalarReadQualification(new NativeScalarReadTaskQualification(tasks));
        var session = query.session("lake", "db");
        // Duplicate key across two accepted generations and a legitimate empty equality result.
        for (long value : List.of(17L, 999_999L)) {
            var plan = queryPlan(value);
            var split = ScalarIndexNativeAcceptanceProbe.select(descriptor, catalog, dependencies, worker, session,
                    new ScalarIndexNativeAcceptanceProbe.Selection(accepted, pin, fieldId, value, plan), secret);
            assertThat(split.getFileDetail().getLanceScalarIndex().getEqualsI64()).isEqualTo(value);
            assertThat(split.getFileDetail().getLanceScalarIndex().getAcceptedSnapshot().getVersion())
                    .isEqualTo(accepted.reference().version());
            var request = request(runtime, owner, split, plan);
            var expected = rows.stream().map(Integer::longValue).filter(row -> row == value).toList();
            assertThat(read(runtime, tasks, request)).containsExactlyElementsOf(expected);
        }
        // Do not release authority until both exact Native result owners are proven drained and retired.
        query.seal();
        query.retire();
        catalog.unpinRetainedSnapshot(key, identity, pin);
        assertThat(anchors.yield(owner)).isTrue();
    }

    private static TaskRequest request(ActualNativeTaskFixture runtime, ExecutionAnchor owner, DataSplit split,
            Plan plan) {
        String id = UUID.randomUUID().toString();
        var request = TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId()).setTaskId(id)
                        .setPlanEpoch(1).setFencingToken((1L << 32) | 1L).setControlEpoch(1)
                        .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                                .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken())))
                .setTaskKind(TaskKind.TASK_KIND_READ)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice"))
                .setSubstraitPlan(plan.toByteString()).setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan.toByteArray()))
                .addSplits(split)
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId(id + ":grant")
                        .setCpuSlots(1).setNativeMemoryBytes(128 * MIB).setShuffleBufferBytes(8 * MIB)
                        .setObjectStoreReadBytes(32 * MIB))
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setDirectResultOutput(true))
                .setDeadlineEpochMs(Math.min(owner.expiresAt().toEpochMilli(), System.currentTimeMillis() + 90_000))
                .build();
        return runtime.bindWorker(request);
    }

    private static List<Long> read(ActualNativeTaskFixture runtime, TaskManager tasks, TaskRequest request)
            throws Exception {
        var submission = SubmitTaskRequest.from(request);
        String id = ActualNativeTaskFixture.submitReadable(tasks, submission);
        var attempt = request.getAttempt();
        await().atMost(Duration.ofSeconds(20)).until(() -> {
            assertThat(tasks.getTaskState(id).orElseThrow()).isNotIn(TaskState.FAILED, TaskState.CANCELLED);
            return WorkerIncarnationControlFixture.nativeHandle(tasks, id, attempt).orElse(0) > 0;
        });
        long handle = WorkerIncarnationControlFixture.nativeHandle(tasks, id, attempt).orElseThrow();
        var result = new ArrayList<Long>();
        try (var allocator = new RootAllocator(64 * MIB);
                var client = FlightClient.builder(allocator,
                        Location.forGrpcInsecure("127.0.0.1", runtime.resultPort())).build();
                var stream = client.getStream(new Ticket(runtime.resultTicket(submission)
                        .getBytes(StandardCharsets.UTF_8)))) {
            while (stream.next()) {
                var root = stream.getRoot();
                assertThat(root.getFieldVectors()).hasSize(1);
                for (int row = 0; row < root.getRowCount(); row++) {
                    assertThat(root.getVector(0).getObject(row)).isInstanceOf(Long.class);
                    result.add((Long) root.getVector(0).getObject(row));
                }
            }
        }
        await().atMost(Duration.ofSeconds(20)).until(() -> tasks.getTaskState(id).orElseThrow() == TaskState.FINISHED);
        await().atMost(Duration.ofSeconds(20)).until(() -> runtime.drainEvidence(handle, request).getDrained());
        tasks.releaseTaskExecutor(id);
        await().atMost(Duration.ofSeconds(20)).until(() ->
                WorkerIncarnationControlFixture.nativeHandle(tasks, id, attempt).isEmpty());
        return result;
    }

    private static Plan queryPlan(long value) {
        var i64 = Type.newBuilder().setI64(Type.I64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
        var bool = Type.newBuilder().setBool(Type.Boolean.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
        var schema = NamedStruct.newBuilder().addNames("id").setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED).addTypes(i64));
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "db", "docs"))));
        var condition = Expression.newBuilder().setScalarFunction(Expression.ScalarFunction.newBuilder()
                .setFunctionReference(1).setOutputType(bool)
                .addArguments(FunctionArgument.newBuilder().setValue(SubstraitRelationLayout.rootFieldReference(0)))
                .addArguments(FunctionArgument.newBuilder().setValue(Expression.newBuilder()
                        .setLiteral(Expression.Literal.newBuilder().setI64(value)))));
        var filtered = Rel.newBuilder().setFilter(FilterRel.newBuilder().setInput(read).setCondition(condition));
        String namespace = FunctionBindingDeclarations.canonicalUrn(FunctionKind.FUNCTION_KIND_SCALAR,
                "comparison", "equal");
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build())
                .addExtensionUrns(SimpleExtensionURN.newBuilder().setExtensionUrnAnchor(1).setUrn(namespace))
                .addExtensions(SimpleExtensionDeclaration.newBuilder().setExtensionFunction(
                        SimpleExtensionDeclaration.ExtensionFunction.newBuilder().setExtensionUrnReference(1)
                                .setFunctionAnchor(1).setName("equal:i64_i64")))
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(filtered).addNames("id")))
                .build();
    }
}
