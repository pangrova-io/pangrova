package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeDatasetFileLimits;
import org.pangrova.connector.api.metadata.NativeOriginalArrowInputAllocation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.LanceDatasetSchemaProfile;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.SerializedConnectorOutputHandle;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.protocol.catalog.NativeWriteBinder;
import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class OriginalArrowProducerAdmissionTest {
    @Test
    void ordinaryFileHandleRequiresItsFilePlanEvenWithTheStandardSchema() {
        var fence = ProtocolChecksums.sha256(new byte[]{1});
        var allocation = new NativeWriteAllocation("s3://warehouse/table", NativeWriteOperation.CREATE, 0,
                fence.getDigest().toByteArray(), "write", "_pangrova/write-staging/write", "generation",
                List.of("id"));
        var handle = new ConnectorOutputTableHandle() {
            @Override public Optional<NativeWriteAllocation> nativeWriteAllocation() {
                return Optional.of(allocation);
            }
            @Override public Optional<NativeDatasetFileLimits> nativeDatasetFileLimits() {
                return Optional.of(new NativeDatasetFileLimits(65536, 1024, 8192));
            }
        };
        var binding = LanceWriteBinding.newBuilder().setDatasetUri(allocation.datasetUri())
                .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE).setWriteId(allocation.writeId())
                .setGeneration(allocation.generation()).setSchemaFenceSha256(fence)
                .setAllocationStagingPrefix(allocation.stagingPrefix()).addAllWriteColumnNames(allocation.writeColumnNames());
        var planned = binding.setOrdinaryFile(OrdinaryFileTaskLease.template(handle)).build();
        NativeOutputAllocationValidation.validateLanceAllocation(planned, handle);
        assertThatIllegalArgumentException().isThrownBy(() -> NativeOutputAllocationValidation.validateLanceAllocation(
                planned.toBuilder().clearOrdinaryFile().build(), handle))
                .withMessage("Native output binding differs from connector allocation");
    }

    @Test
    void originalConnectorCompanionAdmitsItsBoundPrivateProducerOnly() {
        var fence = ProtocolChecksums.sha256(new byte[]{1});
        var output = new NativeWriteAllocation("s3://warehouse/table", NativeWriteOperation.CREATE, 0,
                fence.getDigest().toByteArray(), "write", "_pangrova/write-staging/write", "generation",
                List.of("payload"));
        var schema = new Schema(List.of(
                new Field("payload", new FieldType(true, new ArrowType.Struct(), null,
                        Map.of("ARROW:extension:name", "lance.blob.v2")), List.of(
                            new Field("data", FieldType.nullable(new ArrowType.LargeBinary()), List.of()),
                            new Field("uri", FieldType.nullable(new ArrowType.Utf8()), List.of())))),
                Map.of("lance.blob.managed", "true"));
        var original = OriginalArrowInputAllocationCodec.freeze(output, schema, 8, 4096, 8192, 2);
        ConnectorOutputTableHandle handle = new ConnectorOutputTableHandle() {
            @Override public Optional<NativeWriteAllocation> nativeWriteAllocation() {
                return Optional.of(output);
            }
            @Override public Optional<NativeOriginalArrowInputAllocation> nativeOriginalArrowInputAllocation() {
                return Optional.of(original);
            }
        };
        var attempt = TaskAttemptId.newBuilder().setTaskId("worker-task").setQueryOrJobId("execution")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                        .setOwnerIncarnation("instance").setFencingToken(1)).build();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("catalog").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(1)
                .setConfigurationFingerprint(fence).build();
        var serialized = SerializedConnectorOutputHandle.newBuilder().setPayload(ByteString.copyFromUtf8("original"))
                .addAllWriteColumnNames(output.writeColumnNames());
        serialized.setPayloadChecksum(ProtocolChecksums.sha256(serialized.getPayload()));
        var binding = LanceWriteBinding.newBuilder().setCatalog(catalog).setOutputHandle(serialized)
                .setDatasetUri(output.datasetUri()).setWriteId(output.writeId()).setGeneration(output.generation())
                .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE).setSchemaFenceSha256(fence)
                .setAllocationStagingPrefix(output.stagingPrefix()).addAllWriteColumnNames(output.writeColumnNames());
        var request = TaskRequest.newBuilder().setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_WRITE)
                .setResourceGrant(StageResourceGrant.newBuilder().setSpillBytes(8192).setObjectStoreWriteBytes(8192))
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                        .setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                        .setOutputBinding(WriteOutputBinding.newBuilder().setLance(binding)))).build();
        String root = output.datasetUri() + "/" + NativeWriteBinder.attemptPrefix(output.stagingPrefix(), attempt)
                + "/original-arrow";
        var authority = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(root)
                .setRequireS3Version(true).setExactRevisionScopeSha256(fence.getDigest()).build();
        var planned = OriginalArrowInputTaskPlan.bind(
                request, OriginalArrowInputAllocationCodec.encode(original), authority);
        NativeOutputAllocationValidation.validateTask(planned, handle);
        var received = planned.getExecutionOptions().getWrite().getOutputBinding().getLance();
        assertThatIllegalArgumentException().isThrownBy(() -> NativeOutputAllocationValidation.validate(
                received.toBuilder().setSchemaProfile(
                        LanceDatasetSchemaProfile.LANCE_DATASET_SCHEMA_PROFILE_REALTIME_EVENT).build(), handle))
                .withMessage("Native output binding differs from connector allocation");
        assertThat(OriginalArrowInputTaskPlan.require(planned).getObjectUrisList())
                .containsExactly(root + "/segment-0.arrow", root + "/segment-1.arrow");
    }
}
