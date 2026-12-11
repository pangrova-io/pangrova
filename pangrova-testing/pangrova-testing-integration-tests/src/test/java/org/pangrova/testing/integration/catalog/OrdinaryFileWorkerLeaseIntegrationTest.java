package org.pangrova.testing.integration.catalog;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.lance.LanceColumn;
import org.pangrova.connector.lance.LanceConnectorFactory;
import org.pangrova.connector.lance.LanceOutputHandle;
import org.pangrova.connector.lance.LanceTableHandle;
import org.pangrova.coordinator.metadata.ConnectorWriteBindingFactory;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.OrdinaryOssWritePolicy;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskExecutionOptions;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WriteTaskOptions;
import org.pangrova.protocol.write.NativeWriteBinder;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.IntegerType;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.catalog.WorkerNativeStorageTasks;

import java.net.InetSocketAddress;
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
    void existingConnectorAndBoundTaskSupplyOnlyTheOriginalCreateLease() throws Exception {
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
            try {
                var local = WorkerNativeStorageTasks.prepare(original, enrolled);
                assertThat(original.getWorkerLocalStorageBindingsCount()).isZero();
                assertThat(local.getWorkerLocalStorageBindingsCount()).isOne();
                var policy = local.getWorkerLocalStorageBindings(0).getOrdinaryOssWritePolicy();
                assertThat(policy.getServerSideEncryption())
                        .isEqualTo(OrdinaryOssWritePolicy.ServerSideEncryption.AES256);
                assertThat(policy.getScopeSha256().size()).isEqualTo(32);
                assertThat(local.toBuilder().clearWorkerLocalStorageBindings().build()).isEqualTo(original);
            } finally {
                enrolled.releaseTask(id);
            }
            assertThatIllegalStateException().isThrownBy(() -> WorkerNativeStorageTasks.prepare(original, enrolled));
        } finally {
            server.stop(0);
        }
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
                    .setSubstraitPlanChecksum(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(plan))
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
