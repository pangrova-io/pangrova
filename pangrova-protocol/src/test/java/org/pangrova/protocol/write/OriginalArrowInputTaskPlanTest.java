package org.pangrova.protocol.write;

import com.google.protobuf.ByteString;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceOriginalArrowInputFragment;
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

import java.net.URI;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class OriginalArrowInputTaskPlanTest {
    @Test
    void exactProducerSlotsAndRetainedWinnerUseTheSameAllocation() {
        var fence = ProtocolChecksums.sha256(new byte[] {1});
        var owner = new NativeWriteAllocation("s3://bucket/table", NativeWriteOperation.CREATE, 0,
                fence.getDigest().toByteArray(), "write", "_pangrova/write-staging/write", "generation",
                List.of("id", "payload"));
        var schema = new Schema(List.of(
                new Field("id", FieldType.notNullable(new ArrowType.Int(64, true)), List.of()),
                new Field("payload", new FieldType(true, new ArrowType.Struct(), null,
                        Map.of("ARROW:extension:name", "lance.blob.v2")), List.of(
                            new Field("data", FieldType.nullable(new ArrowType.LargeBinary()), List.of()),
                            new Field("uri", FieldType.nullable(new ArrowType.Utf8()), List.of())))),
                Map.of("lance.blob.managed", "true"));
        var input = OriginalArrowInputAllocationCodec.encode(
                OriginalArrowInputAllocationCodec.freeze(owner, schema, 8, 4096, 8192, 2));
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId("execution").setTaskId("worker-task")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(1)
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                        .setOwnerIncarnation("instance").setFencingToken(1)).build();
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("catalog").setConnectorProvider("lance")
                .setCatalogIncarnationId("incarnation").setCatalogRevision(1)
                .setConfigurationFingerprint(fence).build();
        var handle = SerializedConnectorOutputHandle.newBuilder()
                .setPayload(ByteString.copyFromUtf8("original handle"))
                .addAllWriteColumnNames(owner.writeColumnNames());
        handle.setPayloadChecksum(ProtocolChecksums.sha256(handle.getPayload()));
        var output = LanceWriteBinding.newBuilder().setCatalog(catalog).setOutputHandle(handle)
                .setDatasetUri(owner.datasetUri()).setWriteId(owner.writeId()).setGeneration(owner.generation())
                .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE).setSchemaFenceSha256(fence)
                .setAllocationStagingPrefix(owner.stagingPrefix()).addAllWriteColumnNames(owner.writeColumnNames());
        var initial = TaskRequest.newBuilder().setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_WRITE)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("user"))
                .setResourceGrant(StageResourceGrant.newBuilder().setSpillBytes(8192).setObjectStoreWriteBytes(8192))
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                        .setOutputBinding(WriteOutputBinding.newBuilder().setLance(output)))).build();
        String root = owner.datasetUri() + "/" + NativeWriteBinder.attemptPrefix(owner.stagingPrefix(), attempt)
                + "/original-arrow";
        var authority = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(root)
                .setRequireS3Version(true).setExactRevisionScopeSha256(fence.getDigest()).build();
        var planned = OriginalArrowInputTaskPlan.bind(initial, input, authority);
        var issued = OriginalArrowInputTaskPlan.require(planned);
        assertThat(issued.getObjectUrisList()).containsExactly(root + "/segment-0.arrow", root + "/segment-1.arrow");
        assertThat(NativeWriteBinder.bindAttempt(planned)).isEqualTo(planned);

        // Actual provider receipt fixture: one used slot and one unused reserve.
        String uri = issued.getObjectUris(0);
        var retained = ArtifactObject.newBuilder().setObjectId("original-0").setOpaqueUri(uri)
                .setChecksum(ProtocolChecksums.sha256(new byte[] {2})).setRowCount(8).setSizeBytes(2048)
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT).setObjectRole("TABULAR_DATA")
                .setSourceObjectId(attempt.getTaskId()).setS3VersionId("original-version")
                .setExactRevision(ExactObjectRevisionRef.newBuilder().setProvider(
                        ExactObjectRevisionRef.Provider.PROVIDER_S3).setScopeSha256(fence.getDigest())
                        .setObjectKey(URI.create(uri).getPath().substring(1)).setVersionId("original-version")
                        .setSizeBytes(2048));
        var winner = LanceOriginalArrowInputFragment.newBuilder().setContractVersion(1).setTaskAttempt(attempt)
                .setAllocationSha256(ProtocolChecksums.sha256(issued.toByteArray())).addObjects(retained)
                .setRowsWritten(8).setInputBytes(2048).setIssuedTask(issued).build();
        assertThat(OriginalArrowInputReceiptCodec.require(planned, winner)).isEqualTo(winner);
        assertThat(OriginalArrowInputReceiptCodec.require(planned, winner.toByteArray())).isEqualTo(winner);
    }
}
