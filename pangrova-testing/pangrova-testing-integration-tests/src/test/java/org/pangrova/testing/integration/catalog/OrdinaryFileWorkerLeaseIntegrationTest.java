package org.pangrova.testing.integration.catalog;

import com.google.protobuf.ByteString;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.lance.LanceColumn;
import org.pangrova.connector.lance.LanceConnectorFactory;
import org.pangrova.connector.lance.LanceOutputHandle;
import org.pangrova.connector.lance.LanceOutputHandleCodec;
import org.pangrova.connector.lance.LanceTableHandle;
import org.pangrova.coordinator.metadata.ConnectorWriteBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.DistributedWriteFragment;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.LanceTransactionReference;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.OrdinaryOssWritePolicy;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.protocol.catalog.NativeWriteBinder;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.IntegerType;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.catalog.WorkerNativeStorageTasks;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

class OrdinaryFileWorkerLeaseIntegrationTest {
    private static final String WAREHOUSE = "oss://bucket/warehouse";
    private static final long MIB = 1024L * 1024;

    @Test
    void existingConnectorAndBoundTaskSupplyOnlyTheOriginalCreateLease(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path space) throws Exception {
        var properties = Map.of("warehouse", WAREHOUSE, "native.storage.oss.endpoint", "https://localhost:9443",
                "native.storage.oss.region", "cn-hangzhou", "native.storage.oss.path-style-access", "true",
                "native.storage.oss.tls-enabled", "true", "native.storage.oss.access-key", "test-access",
                "native.storage.oss.secret-key", "test-secret", "native.storage.oss.sse-type", "AES256");
        var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                properties, "", Set.of("tenant"));
        var decl = new CatalogDeploymentResponse("lake", "lance", descriptor.incarnationId(), descriptor.revision(),
                properties, Set.of("tenant"), descriptor.storageContract());
        String token = UUID.randomUUID().toString();
        var server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        byte[] body = JsonMapperFactory.create().writeValueAsBytes(decl);
        server.createContext("/v1/internal/catalog-deployments/lake", exchange -> {
            try (exchange) {
                if (!("Bearer " + token).equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        server.start();
        String coordinator = "http://localhost:" + server.getAddress().getPort();
        var original = task(descriptor);
        var loader = getClass().getClassLoader();
        try (var ordinary = WorkerCatalogRuntime.discover(coordinator, token, loader, Optional.empty());
                var enrolled = WorkerCatalogRuntime.discover(coordinator, token, loader, Optional.empty(), true)) {
            var id = original.getAttempt().getTaskId();
            assertThatIllegalStateException().isThrownBy(() -> ordinary.bindTask(id, original));
            enrolled.bindTask(id, original);
            ByteString scope;
            try {
                var local = WorkerNativeStorageTasks.prepare(original, enrolled);
                assertThat(original.getWorkerLocalStorageBindingsCount()).isZero();
                assertThat(local.getWorkerLocalStorageBindingsCount()).isOne();
                var policy = local.getWorkerLocalStorageBindings(0).getOrdinaryOssWritePolicy();
                assertThat(policy.getServerSideEncryption())
                        .isEqualTo(OrdinaryOssWritePolicy.ServerSideEncryption.AES256);
                scope = policy.getScopeSha256();
                assertThat(scope.size()).isEqualTo(32);
                assertThat(local.toBuilder().clearWorkerLocalStorageBindings().build()).isEqualTo(original);
            } finally {
                enrolled.releaseTask(id);
            }
            assertThatIllegalStateException().isThrownBy(() -> WorkerNativeStorageTasks.prepare(original, enrolled));
            reopenIndependentMetadataPublication(enrolled, ordinary, original, scope, space);
        } finally {
            server.stop(0);
        }
    }

    private static void reopenIndependentMetadataPublication(WorkerCatalogRuntime enrolled, WorkerCatalogRuntime normal,
            TaskRequest original, ByteString scope, java.nio.file.Path space) throws Exception {
        var attempt = original.getAttempt();
        var allocated = original.getExecutionOptions().getWrite().getOutputBinding().getLance();
        var logical = allocated.toBuilder().setTransactionStagingPrefix(allocated.getAllocationStagingPrefix())
                .setOrdinaryFile(allocated.getOrdinaryFile().toBuilder().clearTaskAttempt().clearDataUri()).build();
        var handle = new LanceOutputHandleCodec().deserialize(
                allocated.getOutputHandle().getCodecVersion(), allocated.getOutputHandle().getPayload().toByteArray());
        var source = handle.nativeDatasetFileSource().orElseThrow();
        var fingerprint = Sha256Digests.sha256Hex("joint-candidate");
        var scopeHex = HexFormat.of().formatHex(scope.toByteArray());
        var reservation = new SourcePublicationReservation(source,
                attempt.getQueryOrJobId(), fingerprint, "_pangrova/prepared/" + fingerprint + ".manifest",
                Optional.empty(), scopeHex,
                SourcePublicationReservation.WINNER_CHECKSUM_V3);
        var data = receipt(allocated.getOrdinaryFile().getDataUri(), scopeHex, "original-data");
        String fragmentDigest = Sha256Digests.sha256Hex("original-txn");
        String relative = allocated.getTransactionStagingPrefix() + "/transaction-" + fragmentDigest + ".pb";
        var txn = receipt(source.datasetUri() + "/" + relative, scopeHex, "original-txn");
        var proof = new LanceOrdinaryPublication(reservation, List.of(
                new LanceOrdinaryPublication.Winner(attempt, data, txn, 1, 32)),
                1_700_000_000_000L, Optional.empty(), allocated.getOperation());
        var metadata = LanceWriteFragment.newBuilder().setContractVersion(2)
                .setTaskAttempt(attempt).setDatasetUri(source.datasetUri()).setWriteId(allocated.getWriteId())
                .setOperation(allocated.getOperation()).setSchemaFenceSha256(allocated.getSchemaFenceSha256().getDigest())
                .setRowsWritten(1).setInputBytes(32).setTransaction(LanceTransactionReference
                        .newBuilder().setRelativeObjectKey(relative).setGeneration(allocated.getGeneration())
                        .setSizeBytes(txn.revision().sizeBytes()).setTenantId(source.key().tenant())
                        .setWriteId(allocated.getWriteId()).setTaskAttempt(attempt)
                        .setSha256(ProtocolChecksums.sha256("original-txn".getBytes(
                                StandardCharsets.UTF_8)))
                        .setExactRevision(ObjectRevisionCodec.encode(txn.revision())))
                .build().toByteString();
        var call = PrepareDistributedWriteRequest.newBuilder()
                .setSecurity(original.getSecurity()).setExecutionId(reservation.executionId()).setCommitFingerprint(fingerprint)
                .setOutputBinding(WriteOutputBinding.newBuilder().setLance(logical))
                .setExecutionOwner(attempt.getExecutionOwner()).setIntentExecutionOwner(attempt.getExecutionOwner())
                .setOrdinaryTargetWorkerId("worker-a").setOrdinaryTargetWorker(attempt.getWorkerExecutionIdentity())
                .setControlEpoch(attempt.getControlEpoch()).setObjectPageSize(512).setDeadlineEpochMs(original.getDeadlineEpochMs())
                .setReservation(org.pangrova.protocol.v2.SourcePublicationReservation.newBuilder()
                        .setTenantId(source.key().tenant()).setTableId(source.tableId())
                        .setTableGeneration(source.generation()).setManifestRelativePath(reservation.manifestRelativePath())
                        .setExactRevisionScopeSha256(scope)).addFragments(DistributedWriteFragment
                        .newBuilder().setTaskAttempt(attempt).setCommitMetadata(metadata)
                        .setSha256(ProtocolChecksums.sha256(metadata))).build();
        var worker = URI.create("http://worker.example:9060/v1/native-dataset/control");
        var invocation = new SourcePrepareInvocation(reservation.executionId(),
                fingerprint, "a".repeat(32), 0, "", worker.toString(), Sha256Digests.sha256().digest(call.toByteArray()));
        var issued = call.toBuilder().setInvocationId(invocation.invocationId()).build();
        try (var lease = enrolled.leaseConfirmedOrdinaryPublication(worker, invocation, proof, issued)) {
            assertThat(lease.storageBinding().getOrdinaryOssWritePolicy().getScopeSha256()).isEqualTo(scope);
        }
        assertThatIllegalStateException().isThrownBy(
                () -> normal.leaseConfirmedOrdinaryPublication(worker, invocation, proof, issued));
        OrdinaryPublicationWorkerRoute.verify(space, enrolled, proof, issued);
    }

    private static ExactReceipt receipt(String uri,
            String scope, String original) {
        var bytes = original.getBytes(StandardCharsets.UTF_8);
        return new ExactReceipt(uri,
                new ExactObjectRevision(StorageType.OSS, scope,
                        URI.create(uri).getRawPath().substring(1), original + "-v", bytes.length),
                Sha256Digests.sha256Hex(bytes));
    }

    private static TaskRequest task(CatalogDescriptor descriptor) {
        String id = UUID.randomUUID().toString();
        String dataset = WAREHOUSE + "/" + id + ".lance";
        var table = new LanceTableHandle("lake", "tenant", new SchemaTableName("db", "docs"), id, dataset,
                List.of(new LanceColumn("id", PangrovaType.INTEGER, IntegerType.INSTANCE.getTypeSignature())), Map.of(),
                Sha256Digests.sha256().digest(new byte[] {1}), 0, 1, 0);
        var handle = new LanceOutputHandle(table, new NativeWriteAllocation(dataset, NativeWriteOperation.CREATE, 0,
                table.schemaFence(), UUID.randomUUID().toString(), "_pangrova/write-staging/original",
                UUID.randomUUID().toString(), List.of("id")), "INSERT", null);
        var connector = new LanceConnectorFactory().create("lake", descriptor.properties(), Optional::empty);
        try {
            var output = ConnectorWriteBindingFactory.create(new ConnectorCatalogHandle(descriptor, connector), handle);
            var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(UUID.randomUUID().toString()).setTaskId("ordinary-task")
                    .setPlanEpoch(1).setControlEpoch(1).setFencingToken(1).setExecutionOwner(
                            ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator").setOwnerIncarnation("server")
                                    .setFencingToken(1))
                    .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                            .setAdmissionDomainId(UUID.randomUUID().toString())
                            .setIncarnationId(UUID.randomUUID().toString()));
            var plan = io.substrait.proto.Plan.newBuilder().setVersion(io.substrait.proto.Version.newBuilder()
                    .setMajorNumber(1)).build().toByteString();
            return NativeWriteBinder.bindAttempt(TaskRequest.newBuilder().setAttempt(attempt)
                    .setProtocol(org.pangrova.protocol.descriptor.CanonicalProtocolIdentity.current())
                    .setSubstraitPlan(plan)
                    .setSubstraitPlanChecksum(ProtocolChecksums.sha256(plan))
                    .setDeadlineEpochMs(System.currentTimeMillis() + 120_000L)
                    .setTaskKind(TaskKind.TASK_KIND_WRITE)
                    .setSecurity(SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("alice"))
                    .setResourceGrant(StageResourceGrant.newBuilder().setGrantId("original").setCpuSlots(1)
                            .setNativeMemoryBytes(4 * MIB)
                            .setSpillBytes(64 * MIB).setObjectStoreReadBytes(65 * MIB)
                            .setObjectStoreWriteBytes(65 * MIB))
                    .setExecutionOptions(TaskExecutionOptions.newBuilder().setWrite(WriteTaskOptions.newBuilder()
                            .setFileFormat(FileFormat.FILE_FORMAT_LANCE).setTargetTable("lake.db.docs")
                            .setWriteMode("INSERT").setOutputBinding(output))).build());
        } finally {
            connector.shutdown();
        }
    }
}
