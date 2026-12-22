package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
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
import org.pangrova.protocol.catalog.NativeWriteBinder;
import org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec;

import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class OriginalOssBlobAppendStorageAuthorityTest {
    private static final String ENDPOINT = "https://storage.example.invalid";

    @Test
    void originalOssAppendAllocatesNewInputSlotsUnderItsActualAcceptedRoute() {
        String dataset = "oss://warehouse/db/media.lance";
        String region = "cn-hangzhou";
        var options = Map.of("path-style-access", "true", "sse-type", "AES256", "sse-kms-key-id", "");
        var descriptor = new CatalogDescriptor("catalog", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "oss://warehouse/db", "native.storage.oss.endpoint", ENDPOINT,
                        "native.storage.oss.region", region, "native.storage.oss.path-style-access", "true",
                        "native.storage.oss.tls-enabled", "true", "native.storage.oss.sse-type", "AES256"),
                "", Set.of("tenant"), "incarnation", 3);
        var request = task(descriptor, dataset);
        var execution = request.getExecutionOptions();
        var write = execution.getWrite();
        var output = write.getOutputBinding();
        var lance = output.getLance();
        var source = ObjectLocation.forRoot(
                org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                StorageType.OSS, dataset, ENDPOINT, region, Map.of(), options);
        var sha = lance.getSchemaFenceSha256().getDigest().toByteArray();
        String membership = HexFormat.of().formatHex(sha);
        var accepted = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(
                new org.pangrova.connector.api.metadata.SourceCatalogDeployment("catalog", "incarnation", 3),
                "tenant", "table-id", 1, dataset, 1, "_pangrova/prepared/" + membership + ".manifest",
                sha, sha, 7, "V2", membership, 3, source.revisionScopeSha256());
        var parent = org.pangrova.protocol.source.SourceSnapshotCodec.encode(accepted, lance.getCatalog());
        var append = lance.toBuilder().setDatasetUri(dataset).setExpectedReadVersion(1)
                .setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND).setBaseSnapshot(parent).build();
        var original = request.toBuilder().setExecutionOptions(execution.toBuilder().setWrite(
                write.toBuilder().setOutputBinding(output.toBuilder().setLance(append)))).build();
        var authority = OriginalArrowInputStorageAuthority.resolve(descriptor, original);
        String root = dataset + "/" + NativeWriteBinder.attemptPrefix(append.getAllocationStagingPrefix(),
                original.getAttempt()) + "/original-arrow";
        var expected = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                StorageType.OSS, root, ENDPOINT, region, Map.of(), options);
        assertThat(authority.getRootUri()).isEqualTo(root);
        assertThat(authority.getExactRevisionProvider())
                .isEqualTo(org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_OSS);
        assertThat(authority.getRequireS3Version()).isFalse();
        assertThat(authority.getExactRevisionScopeSha256()).isEqualTo(
                ByteString.copyFrom(HexFormat.of().parseHex(expected.revisionScopeSha256())));
    }

    private static TaskRequest task(CatalogDescriptor descriptor, String dataset) {
        var fence = ProtocolChecksums.sha256(new byte[]{1});
        var allocation = new NativeWriteAllocation(dataset, NativeWriteOperation.CREATE, 0,
                fence.getDigest().toByteArray(), "write", "_pangrova/write-staging/write", "generation",
                List.of("id"));
        var schema = new Schema(List.of(new Field("id",
                FieldType.notNullable(new ArrowType.Int(64, true)), List.of())));
        var original = OriginalArrowInputAllocationCodec.encode(
                OriginalArrowInputAllocationCodec.freeze(allocation, schema, 8, 4096, 8192, 2));
        var handle = SerializedConnectorOutputHandle.newBuilder().setPayload(ByteString.copyFromUtf8("original"))
                .addAllWriteColumnNames(allocation.writeColumnNames());
        handle.setPayloadChecksum(ProtocolChecksums.sha256(handle.getPayload()));
        var binding = LanceWriteBinding.newBuilder().setCatalog(CatalogExecutionBindingFactory.from(descriptor))
                .setOutputHandle(handle).setDatasetUri(dataset).setWriteId(allocation.writeId())
                .setGeneration(allocation.generation()).setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE)
                .setSchemaFenceSha256(fence).setAllocationStagingPrefix(allocation.stagingPrefix())
                .setOriginalInputAllocation(original).addAllWriteColumnNames(allocation.writeColumnNames());
        return TaskRequest.newBuilder().setAttempt(TaskAttemptId.newBuilder().setTaskId("task")
                .setQueryOrJobId("execution").setPlanEpoch(1).setControlEpoch(1).setFencingToken(2)
                .setExecutionOwner(org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId("original-coordinator").setOwnerIncarnation("original-process").setFencingToken(2)))
                .setTaskKind(TaskKind.TASK_KIND_WRITE)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("writer"))
                .setResourceGrant(StageResourceGrant.newBuilder().setSpillBytes(8192).setObjectStoreWriteBytes(8192))
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                        .setTargetTable("catalog.db.media")
                        .setOutputBinding(WriteOutputBinding.newBuilder().setLance(binding)))).build();
    }
}
