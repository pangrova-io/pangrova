package org.pangrova.coordinator.task;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.metadata.NativeDatasetFileLimits;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.protocol.catalog.LanceOrdinaryFilePlan;
import org.pangrova.protocol.catalog.NativeWriteBinder;

import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TaskOrdinaryDatasetFileInventoryTest {
    private static final long MIB = 1024 * 1024;
    private static final String ROOT = "oss://bucket/table.lance";

    @Test
    void ordinaryFileIsAllocatedOnceAndProjectedIntoTheOriginalPhysicalJournal() {
        var request = NativeWriteBinder.bindAttempt(template());
        var allocation = LanceOrdinaryFilePlan.require(request);
        assertThat(NativeWriteBinder.bindAttempt(request)).isEqualTo(request);
        assertThat(allocation.getTaskAttempt()).isEqualTo(request.getAttempt());
        assertThat(allocation.getDataUri()).startsWith(ROOT + "/data/attempt-").endsWith(".lance");
        var fact = TaskPhysicalWriteInventory.projectNative(request);
        assertThat(fact.locations()).containsExactly(allocation.getDataUri());
        assertThat(fact.provider()).isEqualTo("lance");
        assertThat(fact.writeId()).isEqualTo("write");
        assertThat(fact.generation()).isEqualTo("generation");
        assertThat(fact.baseSnapshotId()).isZero();
        assertThat(fact.allocationSha256()).isEqualTo(HexFormat.of().formatHex(
                ProtocolChecksums.sha256(allocation.toByteArray()).getDigest().toByteArray()));

        var next = template().toBuilder().setAttempt(template().getAttempt().toBuilder()
                .setTaskId("worker-task-2").setPartitionId(1)).build();
        var nextRequest = NativeWriteBinder.bindAttempt(next);
        assertThat(TaskPhysicalWriteInventory.projectNative(nextRequest).objectLocation())
                .isNotEqualTo(fact.objectLocation());
        assertThat(CanonicalTaskAdmissionSeals.create(nextRequest))
                .isNotEqualTo(CanonicalTaskAdmissionSeals.create(request));
    }

    @Test
    void ordinaryAllocationCannotBeReinterpretedByDroppingOrReplacingItsMode() {
        var original = template();
        for (String mode : List.of("", "MERGE", "OVERWRITE")) {
            var write = original.getExecutionOptions().getWrite().toBuilder().setWriteMode(mode);
            var changed = original.toBuilder().setExecutionOptions(
                    original.getExecutionOptions().toBuilder().setWrite(write)).build();
            assertThatThrownBy(() -> NativeWriteBinder.bindAttempt(changed))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("original connector allocation");
        }
    }

    private static TaskRequest template() {
        var fence = ProtocolChecksums.sha256(new byte[] {1});
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId("execution").setTaskId("worker-task")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                        .setOwnerIncarnation("instance").setFencingToken(1)).build();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("catalog").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(1)
                .setConfigurationFingerprint(fence).build();
        var handle = SerializedConnectorOutputHandle.newBuilder()
                .setPayload(ByteString.copyFromUtf8("original handle")).addAllWriteColumnNames(List.of("id"));
        handle.setPayloadChecksum(ProtocolChecksums.sha256(handle.getPayload()));
        var output = LanceWriteBinding.newBuilder().setCatalog(catalog).setOutputHandle(handle)
                .setDatasetUri(ROOT).setWriteId("write").setGeneration("generation")
                .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE).setSchemaFenceSha256(fence)
                .setAllocationStagingPrefix("_pangrova/write-staging/write").addWriteColumnNames("id")
                .setOrdinaryFile(LanceOrdinaryFilePlan.template(new NativeDatasetFileLimits(64 * MIB, MIB, 4 * MIB)));
        var plan = io.substrait.proto.Plan.newBuilder().setVersion(
                io.substrait.proto.Version.newBuilder().setMajorNumber(1)).build().toByteString();
        return TaskRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setDeadlineEpochMs(System.currentTimeMillis() + 60_000)
                .setSubstraitPlan(plan).setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan))
                .setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_WRITE)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("user"))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("grant").setCpuSlots(1).setNativeMemoryBytes(4 * MIB)
                        .setSpillBytes(64 * MIB).setObjectStoreWriteBytes(65 * MIB).setObjectStoreReadBytes(65 * MIB))
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                        .setWriteMode("INSERT").setTargetTable("catalog.db.records")
                        .setOutputBinding(WriteOutputBinding.newBuilder().setLance(output)))).build();
    }
}
