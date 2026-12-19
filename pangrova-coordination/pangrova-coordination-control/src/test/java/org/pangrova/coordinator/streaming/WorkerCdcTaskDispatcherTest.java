package org.pangrova.coordinator.streaming;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import com.google.protobuf.ByteString;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergCdcIssuedWrite;
import org.pangrova.protocol.catalog.IcebergIssuedWrite;
import org.pangrova.protocol.catalog.OriginalSdkWriteAdmission;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ConnectorWriteBinding;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.persistence.query.api.exception.JournalWriteException;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerCdcTaskDispatcherTest {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void registersAndDispatchesTheExactCdcTask(boolean originalSdk) {
        var tracker = new CoordinatorTaskTracker();
        var dispatched = new AtomicReference<SubmitTaskRequest>();
        var committed = new AtomicReference<List<TaskStateEvent>>();
        var journal = new InMemoryQueryStateJournal();
        journal.appendQueryEventSync(new QueryStateEvent(JournalEventContext.create(1, "issuer"),
                "query-1", null, null, "RUNNING"));
        TaskDispatcher transport = new TaskDispatcher() {
            @Override
            public SubmitTaskRequest bindControlIdentity(SubmitTaskRequest request) {
                return request.withBoundTask(request.taskRequest().toBuilder()
                        .setAttempt(request.taskRequest().getAttempt().toBuilder().setControlEpoch(19)).build());
            }

            @Override
            public org.pangrova.execution.task.DispatchResult dispatch(SubmitTaskRequest request, WorkerInfo worker) {
                throw new AssertionError("CDC must send the already-bound request");
            }

            @Override
            public org.pangrova.execution.task.DispatchResult dispatchBound(SubmitTaskRequest request, WorkerInfo worker) {
                assertThat(committed.get()).singleElement().satisfies(event -> {
                    assertThat(event.taskId()).isEqualTo(request.taskRequest().getAttempt().getTaskId());
                    assertThat(event.issuance().workerHost()).isEqualTo(worker.host());
                    assertThat(event.issuance().workerHttpPort()).isEqualTo(worker.httpPort());
                    assertThat(event.issuance().admissionSeal())
                            .isEqualTo(CanonicalTaskAdmissionSeals.create(request.taskRequest()).toByteArray());
                    if (originalSdk) {
                        var original = original(request.taskRequest());
                        var inventory = event.issuance().physicalWrite();
                        assertThat(inventory.allocationSha256()).isEqualTo(original.allocation().allocationSha256());
                        assertThat(inventory.objectLocation()).isEqualTo(original.allocation().uri());
                        assertThat(inventory.outputLocations()).isEmpty();
                        assertThat(inventory.locations()).containsExactlyElementsOf(original.allocation().uris());
                    }

                });
                dispatched.set(request);
                return new org.pangrova.execution.task.DispatchResult(
                        worker.host(), request.taskRequest().getAttempt().getTaskId(), null);
            }
        };
        WorkerSelector selector = new WorkerSelector() {
            @Override
            public WorkerInfo select(String tenantId) {
                return worker();
            }

            @Override
            public WorkerInfo selectForCdc(String tenantId, long fixedBytes) {
                assertThat(tenantId).isEqualTo("tenant-a");
                // Fixed placement must cover both the Native and JVM reservations.
                assertThat(fixedBytes).isEqualTo(originalSdk ? 0L : 1_048_576L + 1_048_576L);
                return WorkerSelector.super.selectForCdc(tenantId, fixedBytes);
            }

            @Override
            public org.pangrova.protocol.v2.StageResourceGrant computeResourceLimit(
                    int parallelism, int concurrentStages, WorkerInfo selectedWorker) {
                return org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                        .setGrantId("grant").setCpuSlots(1)
                        .setNativeMemoryBytes(1_048_576).setSpillBytes(32_768)
                        .setObjectStoreReadBytes(131_072).setObjectStoreWriteBytes(16_384).build();
            }
        };
        var adapter = new WorkerCdcTaskDispatcher(transport, selector, tracker, facts -> {
            journal.appendTaskIssuancesSync(facts);
            committed.set(facts);
        }, request -> originalSdk ? Optional.of(original(request)) : Optional.empty(),
                request -> originalSdk, originalSdk ? 24_576 : 0);
        var builder = CanonicalTaskRequestTestFixture.builder(
                "task-1", "query-1", 0, 0, TaskKind.TASK_KIND_CDC_INGEST,
                new byte[0])
                .clearSubstraitPlanChecksum()
                .setSecurity(org.pangrova.protocol.v2.SecurityContext.newBuilder()
                        .setTenantId("tenant-a").setPrincipal("test-user"))
                .setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                        .setGrantId("task-1:grant").setCpuSlots(1).setNativeMemoryBytes(1_048_576)
                        .setJvmHeapBytes(1_048_576))
                .setCdcIngest(originalSdk ? CdcTaskRequestsTest.binding().toBuilder().setWrite(output()).build()
                        : CdcTaskRequestsTest.binding());
        builder.setAttempt(builder.getAttempt().toBuilder().clearWorkerExecutionIdentity());

        if (!originalSdk) {
            assertThat(adapter.eligibleWorkers("tenant-a", builder.getResourceGrant())).isOne();
        }
        adapter.dispatch(builder.build());

        assertThat(dispatched.get().taskRequest().getAttempt().getTaskId()).isEqualTo("task-1");
        assertThat(dispatched.get().taskRequest().getAttempt().getControlEpoch()).isEqualTo(19);
        assertThat(dispatched.get().taskRequest().getAttempt().getWorkerExecutionIdentity())
                .isEqualTo(worker().workerExecutionIdentity().toProto());
        var actual = dispatched.get().taskRequest().getResourceGrant();
        if (originalSdk) {
            assertThat(actual.getNativeMemoryBytes()).isEqualTo(524_288);
            assertThat(actual.getJvmHeapBytes()).isEqualTo(524_288);
            assertThat(actual.getSpillBytes()).isEqualTo(24_576);
            assertThat(actual.getObjectStoreReadBytes()).isEqualTo(131_072);
            assertThat(actual.getObjectStoreWriteBytes()).isEqualTo(16_384);
            assertThat(actual.getGrantId()).isEqualTo("task-1:grant");
        } else {
            assertThat(actual).isEqualTo(builder.getResourceGrant());
        }
        assertThat(tracker.getTaskRequest("task-1")).isSameAs(dispatched.get());
        assertThat(tracker.getTaskState("query-1", "task-1").name()).isEqualTo("SCHEDULED");

        journal.close();
        builder.setAttempt(builder.getAttempt().toBuilder().setTaskId("rejected-task"));
        assertThatThrownBy(() -> adapter.dispatch(builder.build())).isInstanceOf(JournalWriteException.class)
                .hasMessageContaining("journal is closed");
        assertThat(tracker.getTaskRequest("rejected-task")).isNull();
        assertThat(dispatched.get().taskRequest().getAttempt().getTaskId()).isEqualTo("task-1");
    }

    private static final String CATALOG_ID = "00000000-0000-0000-0000-000000000003";

    private static WriteOutputBinding output() {
        var payload = ByteString.copyFromUtf8("original-cdc-merging-output");
        return WriteOutputBinding.newBuilder().setConnector(ConnectorWriteBinding.newBuilder()
                .setCatalog(CatalogExecutionBinding.newBuilder().setConnectorProvider("iceberg")
                        .setCatalogName("lake").setCatalogIncarnationId(CATALOG_ID).setCatalogRevision(1))
                .setOutputHandle(SerializedConnectorOutputHandle.newBuilder().setPayload(payload)
                        .setPayloadChecksum(ProtocolChecksums.sha256(payload)))).build();
    }

    private static OriginalSdkWriteAdmission.IcebergCdc original(org.pangrova.protocol.v2.TaskRequest task) {
        var source = task.getCdcIngest();
        var base = new IcebergIssuedWrite(CanonicalTaskAdmissionSeals.create(task),
                new SourceCatalogDeployment("lake", CATALOG_ID, 1), "tenant-a", "db", "items",
                UUID.fromString(source.getTargetTableUuid()), source.getBaseSnapshotId(), StorageType.S3,
                new CatalogObjectMembership.Scope("a".repeat(64), "s3://fixture-bucket/warehouse/db/items"),
                IcebergIssuedWrite.originalOutputHandleSha256(source.getWrite().toByteArray()));
        return new OriginalSdkWriteAdmission.IcebergCdc(IcebergCdcIssuedWrite.forTask(base, task));
    }

    private static WorkerInfo worker() {
        return new WorkerInfo("w-1", "localhost", 8080, 0, 0,
                org.pangrova.scheduler.api.enums.HealthState.ACTIVE,
                org.pangrova.common.enums.MemoryPressure.NONE,
                0.1, 0, 4L * 1024 * 1024 * 1024,
                java.time.Instant.now(), 0.9, null, 2, null, java.util.List.of(), null,
                TestWorkerInfoBuilder.canonicalInventory(), 0,
                TestWorkerInfoBuilder.executionIdentity("w-1"), null, true);
    }
}
