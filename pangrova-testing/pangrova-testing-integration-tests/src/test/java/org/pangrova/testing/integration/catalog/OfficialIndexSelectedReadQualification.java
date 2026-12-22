package org.pangrova.testing.integration.catalog;

import com.google.protobuf.Any;
import io.substrait.proto.AdvancedExtension;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.coordinator.metadata.OfficialIndexNativeAcceptanceProbe;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.coordinator.query.task.write.WriteCommitFencer;
import org.pangrova.coordinator.task.TestConnectorQuery;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.protocol.substrait.SubstraitProtocolVersion;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.testing.nativefixture.ActualNativeTaskFixture;
import org.pangrova.worker.catalog.NativeOfficialReadTaskQualification;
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

/** Actual original retained exact snapshot → private official ranked read plan → admitted Native task → Flight owner. */
final class OfficialIndexSelectedReadQualification {
    private static final long MIB = 1024 * 1024;

    private OfficialIndexSelectedReadQualification() {}

    static void verify(ActualNativeTaskFixture runtime, TaskManager tasks, JdbcWorkerRegistry registry,
            JdbcManagedSourceCatalog catalog, LanceOrdinaryFileOwnerIntegrationTest.Original original,
            SourceSnapshot accepted, int fieldId, ExecutionAnchor owner, JdbcExecutionAnchorStore anchors,
            String secret, boolean vector) throws Exception {
        var query = new TestConnectorQuery(owner.executionId(), "alice", "tenant", Map.of());
        var pin = new SnapshotPinOwner("official-read:" + owner.executionId(), 0, UUID.randomUUID().toString());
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
        var spec = OfficialIndexTestSource.spec(vector);
        runtime.executor().installOfficialReadQualification(new NativeOfficialReadTaskQualification(tasks.currentAdmissionOwner(), spec::equals));
        var session = new QuerySession(owner.executionId(), Map.of("user", "alice"), null, "tenant",
                java.util.Optional.of(query.authority()), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        var plan = queryPlan(fieldId, vector);
        var split = OfficialIndexNativeAcceptanceProbe.select(original.descriptor(), catalog, dependencies,
                worker, session, new OfficialIndexNativeAcceptanceProbe.Selection(accepted, pin, plan), secret,
                (control, connector) -> org.pangrova.connector.lance.OrdinaryPublicationAcceptanceProbe.originalSplits(
                        catalog, original.output(), connector, accepted.reference(), control));
        assertThat(split.getFileDetail().getLanceOfficialIndex().getSpec()).isEqualTo(spec);
        assertThat(split.getFileDetail().getLanceOfficialIndex().getAcceptedSnapshot().getVersion())
                .isEqualTo(accepted.reference().version());
        var request = request(runtime, owner, split, plan);
        assertThat(org.pangrova.protocol.catalog.CanonicalTaskRequests
                .requiresOriginalWorkerPlacement(request)).isTrue();
        var ranked = read(runtime, tasks, request, vector);
        var ids = ranked.stream().map(Hit::id).toList();
        if (vector) {
            assertThat(ids).containsExactly(400L, 401L, 399L, 402L);
            for (var hit : ranked) {
                float delta = 2.0f * hit.id() - OfficialIndexTestSource.QUERY;
                assertThat(hit.score()).isCloseTo(delta * delta, org.assertj.core.api.Assertions.offset(0.0001f));
            }
        } else {
            assertThat(ids).containsExactlyInAnyOrder(255L, 400L, 511L);
            assertThat(ranked.get(0).id()).isEqualTo(400L);
            assertThat(ranked).allMatch(hit -> hit.score() > 0.0f && Float.isFinite(hit.score()));
            for (int i = 1; i < ranked.size(); i++) {
                assertThat(ranked.get(i - 1).score()).isGreaterThanOrEqualTo(ranked.get(i).score());
            }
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
                .addAllResultColumnTypes(org.pangrova.protocol.catalog.NativeOfficialIndexReadCodec.resultColumnTypes(
                        plan, List.of()))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId(id + ":grant")
                        .setCpuSlots(1).setNativeMemoryBytes(128 * MIB).setShuffleBufferBytes(8 * MIB)
                        .setObjectStoreReadBytes(32 * MIB))
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setDirectResultOutput(true))
                .setDeadlineEpochMs(Math.min(owner.expiresAt().toEpochMilli(), System.currentTimeMillis() + 90_000))
                .build();
        return runtime.bindWorker(request);
    }

    private record Hit(long id, float score) {}

    private static List<Hit> read(ActualNativeTaskFixture runtime, TaskManager tasks, TaskRequest request,
            boolean vector) throws Exception {
        var submission = SubmitTaskRequest.from(request);
        String id = ActualNativeTaskFixture.submitReadable(tasks, submission);
        var attempt = request.getAttempt();
        await().atMost(Duration.ofSeconds(20)).until(() -> {
            assertThat(tasks.getTaskState(id).orElseThrow()).isNotIn(TaskState.FAILED, TaskState.CANCELLED);
            return WorkerIncarnationControlFixture.nativeHandle(tasks, id, attempt).orElse(0) > 0;
        });
        long handle = WorkerIncarnationControlFixture.nativeHandle(tasks, id, attempt).orElseThrow();
        var result = new ArrayList<Hit>();
        try (var allocator = new RootAllocator(64 * MIB);
                var client = FlightClient.builder(allocator,
                        Location.forGrpcInsecure("127.0.0.1", runtime.resultPort())).build();
                var stream = client.getStream(new Ticket(runtime.resultTicket(submission)
                        .getBytes(StandardCharsets.UTF_8)))) {
            while (stream.next()) {
                var root = stream.getRoot();
                assertThat(root.getFieldVectors()).hasSize(3);
                if (vector) {
                    assertThat(root.getVector(1).getField().getMetadata())
                            .containsEntry("ARROW:extension:name", "pangrova.vector")
                            .containsEntry("ARROW:extension:metadata", Integer.toString(OfficialIndexTestSource.DIMENSIONS));
                }
                assertThat(root.getVector(2).getField().getName()).isEqualTo(vector ? "_distance" : "_score");
                for (int row = 0; row < root.getRowCount(); row++) {
                    long rowId = (Long) root.getVector(0).getObject(row);
                    OfficialIndexTestSource.requireValue(rowId, root.getVector(1).getObject(row), vector);
                    assertThat(root.getVector(2).getObject(row)).isInstanceOf(Float.class);
                    result.add(new Hit(rowId, (Float) root.getVector(2).getObject(row)));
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

    private static Plan queryPlan(int fieldId, boolean vector) {
        var spec = OfficialIndexTestSource.spec(vector);
        String field = OfficialIndexTestSource.field(vector);
        var search = org.pangrova.protocol.v2.LanceOfficialIndexQuery.newBuilder();
        if (vector) {
            search.setVector(org.pangrova.protocol.v2.LanceOfficialVectorL2Query.newBuilder()
                    .addAllValues(List.of(OfficialIndexTestSource.QUERY, 0.0f, 0.0f, 0.0f))
                    .setK(OfficialIndexTestSource.TOP_K));
        } else {
            search.setText(org.pangrova.protocol.v2.LanceOfficialBm25MatchQuery.newBuilder()
                    .setText("orchid").setLimit(16));
        }
        var intent = org.pangrova.protocol.v2.LanceOfficialIndexReadIntent.newBuilder().setSourceId("lake.db.docs")
                .setFieldId(fieldId).setFieldName(field).setSpec(spec).setQuery(search)
                .addAllPhysicalProjection(List.of("id", field)).build();
        var i64 = Type.newBuilder().setI64(Type.I64.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
        var score = Type.newBuilder().setFp32(Type.FP32.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)).build();
        var selected = vector ? Type.newBuilder().setList(Type.List.newBuilder().setType(score)
                .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build()
                : Type.newBuilder().setString(Type.String.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_NULLABLE)).build();
        var names = List.of("id", field, vector ? "_distance" : "_score");
        var schema = NamedStruct.newBuilder().addAllNames(names).setStruct(Type.Struct.newBuilder()
                .addTypes(i64).addTypes(selected).addTypes(score));
        var read = Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(ReadRel.NamedTable.newBuilder().addAllNames(List.of("lake", "db", "docs")))
                .setAdvancedExtension(AdvancedExtension.newBuilder().setEnhancement(Any.pack(intent))));
        return Plan.newBuilder().setVersion(SubstraitProtocolVersion.build())
                .addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder().setInput(read).addAllNames(names))).build();
    }
}
