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
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.source.SourceSnapshotCodec;

import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

    @Test
    void originalTypedAppendUsesSamePrivateAllocationAndParentOnBothProviders() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            for (long version : List.of(1L, 2L)) {
                var fixture = extentFixture(provider, version);
                var authority = OriginalArrowInputStorageAuthority.resolve(fixture.descriptor(), fixture.task());
                var binding = lance(fixture.task());
                String root = binding.getDatasetUri() + "/" + NativeWriteBinder.attemptPrefix(
                        binding.getAllocationStagingPrefix(), fixture.task().getAttempt()) + "/original-arrow";
                var expected = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                        provider, root, ENDPOINT, fixture.region(), Map.of(), fixture.options());
                assertThat(authority.getRootUri()).isEqualTo(root);
                assertThat(authority.getRequireS3Version()).isEqualTo(provider == StorageType.S3);
                assertThat(authority.getExactRevisionScopeSha256())
                        .isEqualTo(ByteString.fromHex(expected.revisionScopeSha256()));
                var issued = OriginalArrowInputTaskPlan.bind(fixture.task(), binding.getOriginalInputAllocation(), authority);
                assertThat(lance(issued).getBaseSnapshot()).isEqualTo(binding.getBaseSnapshot());
                assertThat(OriginalArrowInputTaskPlan.require(issued).getObjectUrisList())
                        .containsExactly(root + "/segment-0.arrow", root + "/segment-1.arrow");
            }
        }
    }

    @Test
    void unknownOrInconsistentTypedAppendNeverFallsBackOrIssuesInputAuthority() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var fixture = extentFixture(provider);
            var task = fixture.task();
            var binding = lance(task);
            var parent = binding.getBaseSnapshot();
            var wrongSchema = ProtocolChecksums.sha256(new byte[]{99});
            var invalid = List.of(
                    binding.toBuilder().setBaseSnapshot(parent.toBuilder().setClosureProfileValue(1)).build(),
                    binding.toBuilder().setBaseSnapshot(parent.toBuilder().setClosureProfileValue(77)).build(),
                    binding.toBuilder().setBaseSnapshot(parent.toBuilder().setTenantId("other")).build(),
                    binding.toBuilder().setBaseSnapshot(parent.toBuilder()
                            .setExactRevisionScopeSha256(ByteString.copyFrom(new byte[32]))).build(),
                    binding.toBuilder().setBaseSnapshot(parent.toBuilder().setPhysicalSchemaSha256(wrongSchema)).build(),
                    binding.toBuilder().setExpectedReadVersion(3).build(),
                    binding.toBuilder().setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE).build(),
                    binding.toBuilder().setOriginalInputAllocation(binding.getOriginalInputAllocation().toBuilder()
                            .setWriteId("different")).build(),
                    binding.toBuilder().setOriginalInputAllocation(binding.getOriginalInputAllocation().toBuilder()
                            .setLogicalSchemaSha256(wrongSchema)).build(),
                    binding.toBuilder().setOriginalInputAllocation(binding.getOriginalInputAllocation().toBuilder()
                            .setRetainedMedia(org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput.getDefaultInstance()))
                            .build());
            for (var wrong : invalid) {
                assertThatThrownBy(() -> OriginalArrowInputStorageAuthority.resolve(fixture.descriptor(),
                        bind(task, wrong))).isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    void typedDestinationFileKeepsSeparateOriginalS3SourceAndRejectsWrongOwner() {
        var fixture = extentFixture(StorageType.S3, 1);
        var original = lance(fixture.task());
        var file = OriginalRetainedFileTaskFixture.attach(original, fixture.task().getAttempt().getQueryOrJobId());
        var task = bind(fixture.task(), file).toBuilder().setResourceGrant(fixture.task().getResourceGrant().toBuilder()
                .setObjectStoreReadBytes(24).setSpillBytes(8192 + 24)).build();
        var authority = OriginalArrowInputStorageAuthority.resolve(fixture.descriptor(), task);
        var issued = OriginalArrowInputTaskPlan.bind(task, file.getOriginalInputAllocation(), authority);
        assertThat(OriginalArrowInputTaskPlan.require(issued).getTaskAttempt()).isEqualTo(task.getAttempt());
        assertThat(lance(issued).getOriginalInputAllocation().getRetainedFile().getSourceSnapshot()
                .getClosureProfileValue()).isZero();
        assertThat(lance(issued).getBaseSnapshot().getClosureProfileValue()).isEqualTo(2);
        assertThatThrownBy(() -> OriginalArrowInputStorageAuthority.resolve(fixture.descriptor(),
                bind(task, OriginalRetainedFileTaskFixture.attach(original, "foreign"))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private record ExtentFixture(CatalogDescriptor descriptor, TaskRequest task, String region,
            Map<String, String> options) {}

    private static ExtentFixture extentFixture(StorageType provider) {
        return extentFixture(provider, 2);
    }

    private static ExtentFixture extentFixture(StorageType provider, long version) {
        String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
        String dataset = scheme + "://warehouse/db/media.lance";
        String region = provider == StorageType.OSS ? "cn-hangzhou" : "test-region";
        String prefix = "native.storage." + scheme + ".";
        var properties = new java.util.HashMap<>(Map.of("warehouse", scheme + "://warehouse/db",
                prefix + "endpoint", ENDPOINT, prefix + "region", region,
                prefix + "path-style-access", "true", prefix + "tls-enabled", "true"));
        if (provider == StorageType.OSS) properties.put(prefix + "sse-type", "AES256");
        var descriptor = new CatalogDescriptor("catalog", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                properties, "", Set.of("tenant"), "incarnation", 3);
        var task = task(descriptor, dataset, NativeWriteOperation.APPEND, version);
        var binding = lance(task);
        var options = provider == StorageType.OSS ? CatalogStorageRoutingContract.ordinaryOssWriteOptions(properties)
                : Map.of("path-style-access", "true");
        var route = ObjectLocation.forRoot(org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                provider, dataset, ENDPOINT, region, Map.of(), options);
        var hash = binding.getSchemaFenceSha256().getDigest().toByteArray();
        String membership = "ab".repeat(32);
        var accepted = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(
                new org.pangrova.connector.api.metadata.SourceCatalogDeployment("catalog", "incarnation", 3),
                "tenant", "table-id", 1, dataset, version, "_pangrova/prepared/" + membership + ".manifest",
                hash, hash, 7, "V2", membership, 3, route.revisionScopeSha256());
        return new ExtentFixture(descriptor, bind(task, binding.toBuilder()
                .setBaseSnapshot(SourceSnapshotCodec.encodeExtent(accepted, binding.getCatalog())).build()),
                region, options);
    }

    private static LanceWriteBinding lance(TaskRequest task) {
        return task.getExecutionOptions().getWrite().getOutputBinding().getLance();
    }

    private static TaskRequest bind(TaskRequest task, LanceWriteBinding lance) {
        var options = task.getExecutionOptions();
        var write = options.getWrite();
        return task.toBuilder().setExecutionOptions(options.toBuilder().setWrite(write.toBuilder()
                .setOutputBinding(write.getOutputBinding().toBuilder().setLance(lance)))).build();
    }

    private static TaskRequest task(CatalogDescriptor descriptor, String dataset) {
        return task(descriptor, dataset, NativeWriteOperation.CREATE, 0);
    }

    private static TaskRequest task(CatalogDescriptor descriptor, String dataset,
            NativeWriteOperation operation, long readVersion) {
        var fence = ProtocolChecksums.sha256(new byte[]{1});
        var allocation = new NativeWriteAllocation(dataset, operation, readVersion,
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
                .setGeneration(allocation.generation()).setOperation(
                        org.pangrova.protocol.write.LanceWriteOperationCodec.encode(operation)).setExpectedReadVersion(readVersion)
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
