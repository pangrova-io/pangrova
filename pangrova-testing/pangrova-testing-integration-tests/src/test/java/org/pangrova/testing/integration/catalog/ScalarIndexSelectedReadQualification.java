package org.pangrova.testing.integration.catalog;

import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import io.substrait.proto.Plan;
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
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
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

    record ReadOwner(ExecutionAnchorStore anchors, ExecutionAnchor anchor) {}

    static void verify(ActualNativeTaskFixture runtime, TaskManager tasks, WorkerRegistry registry,
            ManagedSourceCatalog catalog, CatalogDescriptor descriptor, SourceSnapshot accepted, int fieldId,
            ReadOwner readOwner, String secret, List<Integer> rows, int segments, boolean residual) throws Exception {
        var anchors = readOwner.anchors();
        var owner = readOwner.anchor();
        var query = new TestConnectorQuery(owner.executionId(), "alice", "tenant", Map.of());
        var pin = new SnapshotPinOwner("index-read:" + owner.executionId(), 0, accepted.reference().membershipId());
        var key = accepted.table().key();
        var identity = SourceRetentionIdentity.from(accepted.reference());
        var pins = (org.pangrova.protocol.catalog.NativeObservedIndexPins) catalog;
        assertThat(pins.pinObservedScalarIndex(key, accepted.reference(), "id", owner.executionId(), pin,
                3 - segments)).isEmpty();
        var observedCoverage = com.google.protobuf.ByteString.EMPTY;
        if (residual) {
            assertThat(pins.pinObservedScalarIndex(key, accepted.reference(), "id", owner.executionId(), pin,
                    segments)).isEmpty();
            var observed = pins.pinObservedResidualScalarIndex(
                    key, accepted.reference(), "id", owner.executionId(), pin)
                    .orElseThrow();
            assertThat(observed.fieldId()).isEqualTo(fieldId);
            observedCoverage = observed.residualSha256();
            assertThat(observedCoverage.size()).isEqualTo(32);
        } else {
            assertThat(pins.pinObservedScalarIndex(key, accepted.reference(), "id", owner.executionId(), pin,
                    segments)).contains(fieldId);
        }
        var held = catalog.validateRetainedSnapshot(key, identity, pin);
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
        var actual = org.pangrova.worker.jni.NativeCapabilityLoader.loadInventory().inventory();
        var profile = residual ? NativeScalarIndexReadProfile.EXACT_TWO_RESIDUAL
                : segments == 1 ? org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile.SINGLE
                : org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile.EXACT_TWO;
        var release = new org.pangrova.protocol.catalog.LanceScalarIndexReadQualification(
                "b".repeat(64), org.pangrova.common.crypto.Sha256Digests.sha256Hex(actual.toByteArray()), profile);
        runtime.executor().setScalarReadQualification(
                new NativeScalarReadTaskQualification(tasks.currentAdmissionOwner(), release, actual));
        var session = new QuerySession(owner.executionId(), Map.of("user", "alice"), null, "tenant",
                java.util.Optional.of(query.authority()), new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
        // Duplicate key across two accepted generations and a legitimate empty equality result.
        for (long value : residual ? List.of(17L, 100L, 999_999L) : List.of(17L, 999_999L)) {
            var plan = queryPlan(value);
            var split = ScalarIndexNativeAcceptanceProbe.select(descriptor, catalog, dependencies, worker, session,
                    new ScalarIndexNativeAcceptanceProbe.Selection(accepted, pin, fieldId, value, plan, profile),
                    secret);
            var selected = split.getFileDetail().getLanceScalarIndex();
            assertThat(selected.getEqualsI64()).isEqualTo(value);
            assertThat(selected.getResidualCoverageSha256()).isEqualTo(observedCoverage);
            assertThat(selected.getContributorUuidsCount()).isEqualTo(segments == 2 ? 2 : 0);
            assertThat(split.getFileDetail().getLanceScalarIndex().getAcceptedSnapshot().getVersion())
                    .isEqualTo(accepted.reference().version());
            var request = request(runtime, owner, split, plan);
            assertThat(org.pangrova.protocol.catalog.CanonicalTaskRequests.requiresOriginalWorkerPlacement(request))
                    .isTrue();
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

    private static Plan queryPlan(long value) throws Exception {
        var root = org.apache.calcite.jdbc.CalciteSchema.createRootSchema(false);
        root.plus().add("lake", new org.apache.calcite.schema.impl.AbstractSchema())
                .add("db", new org.apache.calcite.schema.impl.AbstractSchema())
                .add("docs", new org.apache.calcite.schema.impl.AbstractTable() {
                    @Override public org.apache.calcite.rel.type.RelDataType getRowType(
                            org.apache.calcite.rel.type.RelDataTypeFactory factory) {
                        var type = factory.createTypeWithNullability(
                                factory.createSqlType(org.apache.calcite.sql.type.SqlTypeName.BIGINT), true);
                        return factory.builder().add("id", type).build();
                    }
                });
        var planner = new org.pangrova.planner.analysis.PangrovaPlanner(root, List.of("lake", "db"));
        var compiler = new org.pangrova.planner.analysis.SqlCompiler(planner,
                new org.pangrova.planner.substrait.SubstraitConverter(),
                new org.pangrova.planner.substrait.SubstraitPlanSerializer());
        var planned = planner.plan("SELECT id FROM lake.db.docs WHERE id = CAST(" + value + " AS BIGINT)")
                .toPlannedQuery();
        return SubstraitPlanCodec.parse(planned.serializeValidated(compiler));
    }
}
