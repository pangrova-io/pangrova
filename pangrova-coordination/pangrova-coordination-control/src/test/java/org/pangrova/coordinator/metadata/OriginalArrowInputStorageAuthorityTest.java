package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.metadata.api.catalog.CatalogHealthStatus;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.ExecutionOwnerIdentity;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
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

import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

class OriginalArrowInputStorageAuthorityTest {
    private static final String ROOT = "s3://warehouse/db/media.lance";
    private static final String ENDPOINT = "https://storage.example.invalid";
    private static final String REGION = "test-region";

    private static CatalogDescriptor deployment() {
        return new CatalogDescriptor("catalog", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("warehouse", "s3://warehouse", "native.storage.s3.endpoint", ENDPOINT,
                        "native.storage.s3.region", REGION, "native.storage.s3.path-style-access", "true",
                        "native.storage.s3.tls-enabled", "true"), "", Set.of("tenant"), "incarnation", 3);
    }

    @Test
    void dispatcherFreezesOriginalGenerationAfterFinalAuthorityAndReopensItWithoutReresolving() {
        var descriptor = deployment();
        var initial = task(descriptor);
        var resolutions = new AtomicInteger();
        var registry = new CatalogRegistry(memoryTableStores(), new MetadataBootstrapTest.InMemoryCatalogDeployments(),
                MetadataOnlyHandle::new, null, null);
        registry.register(descriptor);
        var authority = new OriginalArrowInputStorageAuthority(registry);
        try (var dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider())) {
            dispatcher.setControlEpochSupplier(() -> 7);
            dispatcher.setExecutionOwnerResolver(ignored -> new ExecutionOwnerIdentity("owner", "instance", 5));
            dispatcher.setOriginalInputStorageResolver(task -> {
                resolutions.incrementAndGet();
                assertThat(task.getAttempt().getControlEpoch()).isEqualTo(7);
                assertThat(task.getAttempt().getExecutionOwner().getFencingToken()).isEqualTo(5);
                return authority.resolve(task);
            });
            var issued = dispatcher.bindControlIdentity(SubmitTaskRequest.from(initial));
            var task = issued.taskRequest();
            var original = OriginalArrowInputTaskPlan.require(task);
            var binding = task.getExecutionOptions().getWrite().getOutputBinding().getLance();
            String root = ROOT + "/" + NativeWriteBinder.attemptPrefix(
                    binding.getAllocationStagingPrefix(), task.getAttempt()) + "/original-arrow";
            var route = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE,
                    StorageType.S3, root, ENDPOINT, REGION, Map.of(), Map.of("path-style-access", "true"));
            assertThat(original.getStorageAuthority().getCatalog()).isEqualTo(binding.getCatalog());
            assertThat(original.getStorageAuthority().getRootUri()).isEqualTo(root);
            assertThat(original.getStorageAuthority().getExactRevisionScopeSha256())
                    .isEqualTo(ByteString.copyFrom(HexFormat.of().parseHex(route.revisionScopeSha256())));
            assertThat(original.getObjectUrisList())
                    .containsExactly(root + "/segment-0.arrow", root + "/segment-1.arrow");
            assertThat(dispatcher.bindControlIdentity(issued).taskRequest()).isEqualTo(task);
            assertThat(resolutions.get()).isOne();
        } finally {
            registry.shutdown();
        }
    }

    @Test
    void rejectedArrowRetiresOnlyOriginalAttemptAndObservesAnUncertainDelete() {
        var catalog = deployment();
        TaskRequest issued;
        try (var dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), new NoOpTracingProvider())) {
            dispatcher.setControlEpochSupplier(() -> 7);
            dispatcher.setExecutionOwnerResolver(ignored -> new ExecutionOwnerIdentity("owner", "instance", 5));
            dispatcher.setOriginalInputStorageResolver(task -> OriginalArrowInputStorageAuthority.resolve(catalog, task));
            issued = dispatcher.bindControlIdentity(SubmitTaskRequest.from(task(catalog))).taskRequest();
        }
        var plan = OriginalArrowInputTaskPlan.require(issued);
        var source = new org.pangrova.connector.api.metadata.SourceTableState(
                new org.pangrova.connector.api.metadata.SourceTableKey("tenant",
                        new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "media")),
                "physical", ROOT, 1, 1, 0, 0, ProtocolChecksums.sha256(new byte[]{1}).getDigest().toByteArray(),
                new byte[]{1});
        var uri = plan.getObjectUris(0);
        var revision = org.pangrova.protocol.v2.ExactObjectRevisionRef.newBuilder()
                .setProvider(org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_S3)
                .setScopeSha256(plan.getStorageAuthority().getExactRevisionScopeSha256())
                .setObjectKey(java.net.URI.create(uri).getPath().substring(1))
                .setVersionId("created-version").setSizeBytes(128);
        var slot = org.pangrova.protocol.v2.ArtifactObject.newBuilder().setObjectId("arrow")
                .setOpaqueUri(uri).setChecksum(ProtocolChecksums.sha256(new byte[]{2})).setSizeBytes(128)
                .setObjectRole("TABULAR_DATA").setRowCount(1).setSourceObjectId(issued.getAttempt().getTaskId())
                .setScope(org.pangrova.protocol.v2.ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT)
                .setS3VersionId("created-version").setExactRevision(revision).build();
        var fragment = org.pangrova.protocol.v2.LanceOriginalArrowInputFragment.newBuilder()
                .setTaskAttempt(issued.getAttempt()).setContractVersion(1)
                .setAllocationSha256(ProtocolChecksums.sha256(plan.toByteArray())).setIssuedTask(plan)
                .addObjects(slot).setRowsWritten(1).setInputBytes(128).build();
        var live = new java.util.concurrent.atomic.AtomicBoolean();
        var effects = new java.util.ArrayList<String>();
        var expected = ArtifactStorageAuthorityContract.decodeTypedRevision(slot).orElseThrow();
        var accessorType = org.pangrova.filesystem.api.object.ObjectStoreAccessor.class;
        var accessor = accessorType.cast(java.lang.reflect.Proxy.newProxyInstance(accessorType.getClassLoader(),
                new Class<?>[]{accessorType}, (proxy, method, args) -> {
                    if (method.getName().equals("storageType")) return StorageType.S3;
                    if (method.getName().equals("supportsExactVersionReads")) return true;
                    assertThat(args[1]).isEqualTo(expected);
                    ((Runnable) args[3]).run();
                    effects.add(method.getName());
                    if (method.getName().equals("reclaimRevisionWithEvidence")) throw new java.io.IOException("lost reply");
                    return java.util.Optional.of(new org.pangrova.common.file.ExactObjectReclaimEvidence(
                            expected, (String) args[2], org.pangrova.common.enums.ExactObjectReclaimObservation.ALREADY_ABSENT,
                            org.pangrova.common.enums.ExactObjectAbsenceReason.NO_SUCH_VERSION));
                }));
        var provider = new org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider() {
            @Override public StorageType storageType() { return StorageType.S3; }
            @Override public org.pangrova.filesystem.api.object.ObjectStoreAccessor accessor(
                    org.pangrova.filesystem.api.profile.StorageProfile profile) { return accessor; }
            @Override public void close() {}
        };
        Runnable owner = () -> { if (!live.get()) throw new SecurityException("lost owner"); };
        var changed = fragment.toBuilder().setObjects(0, slot.toBuilder().setOpaqueUri(plan.getObjectUris(1))).build();
        assertThatThrownBy(() -> new RejectedArrowInputs(catalog, source, Map.of(issued, changed.toByteString()),
                owner, ignored -> provider, Map::of)).isInstanceOf(IllegalArgumentException.class);
        var cleanup = new RejectedArrowInputs(catalog, source, Map.of(issued, fragment.toByteString()),
                owner, ignored -> provider, Map::of);
        assertThatThrownBy(cleanup::run).isInstanceOf(SecurityException.class);
        assertThat(effects).isEmpty();
        live.set(true);
        assertThatThrownBy(cleanup::run).isInstanceOf(java.io.UncheckedIOException.class);
        cleanup.run();
        cleanup.run();
        assertThat(effects).containsExactly("reclaimRevisionWithEvidence", "observeRevisionAbsence");
    }

    /** Only deployed catalog identity is used by the original-input planning path. */
    private record MetadataOnlyHandle(CatalogDescriptor descriptor) implements CatalogHandle {
        @Override public CatalogDescriptor getDescriptor() { return descriptor; }
        @Override public CatalogState getState() { return descriptor.state(); }
        @Override public void setState(CatalogState state) { throw new UnsupportedOperationException(); }
        @Override public ConnectorMetadata getMetadata(ConnectorSession session) {
            throw new UnsupportedOperationException();
        }
        @Override public ConnectorSplitManager getSplitManager() { throw new UnsupportedOperationException(); }
        @Override public ConnectorPageSourceProvider getPageSourceProvider() {
            throw new UnsupportedOperationException();
        }
        @Override public CatalogHealthStatus checkHealth() { return CatalogHealthStatus.healthy(); }
        @Override public void shutdown() { }
    }

    private static TaskRequest task(CatalogDescriptor descriptor) {
        var fence = ProtocolChecksums.sha256(new byte[]{1});
        var allocation = new NativeWriteAllocation(ROOT, NativeWriteOperation.CREATE, 0,
                fence.getDigest().toByteArray(), "write", "_pangrova/write-staging/write", "generation",
                List.of("id"));
        var schema = new Schema(List.of(new Field("id", FieldType.notNullable(new ArrowType.Int(64, true)), List.of())));
        var original = OriginalArrowInputAllocationCodec.encode(
                OriginalArrowInputAllocationCodec.freeze(allocation, schema, 8, 4096, 8192, 2));
        var handle = SerializedConnectorOutputHandle.newBuilder().setPayload(ByteString.copyFromUtf8("original"))
                .addAllWriteColumnNames(allocation.writeColumnNames());
        handle.setPayloadChecksum(ProtocolChecksums.sha256(handle.getPayload()));
        var binding = LanceWriteBinding.newBuilder().setCatalog(CatalogExecutionBindingFactory.from(descriptor))
                .setOutputHandle(handle).setDatasetUri(ROOT).setWriteId(allocation.writeId())
                .setGeneration(allocation.generation()).setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE)
                .setSchemaFenceSha256(fence).setAllocationStagingPrefix(allocation.stagingPrefix())
                .setOriginalInputAllocation(original).addAllWriteColumnNames(allocation.writeColumnNames());
        return TaskRequest.newBuilder().setAttempt(TaskAttemptId.newBuilder().setTaskId("task")
                .setQueryOrJobId("execution").setPlanEpoch(1).setFencingToken(2))
                .setTaskKind(TaskKind.TASK_KIND_WRITE)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("writer"))
                .setResourceGrant(StageResourceGrant.newBuilder().setSpillBytes(8192).setObjectStoreWriteBytes(8192))
                .setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                        .setTargetTable("catalog.db.media")
                        .setOutputBinding(WriteOutputBinding.newBuilder().setLance(binding)))).build();
    }
}
