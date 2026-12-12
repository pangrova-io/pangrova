package org.pangrova.worker.catalog;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.sun.net.httpserver.HttpServer;
import io.substrait.proto.ExtensionLeafRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Plan;
import io.substrait.proto.PlanRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelRoot;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.catalog.CatalogDeploymentResponse;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.TabularOutputCohort;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TrainingReadDetail;
import org.pangrova.protocol.v2.TrainingReadObjectRange;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Actual authenticated deployment HTTP, installed connector SPI, and private Worker-local route resolution. */
class QualifiedTrainingArtifactAdmissionTest {
    private static final String ROOT = "oss://bucket/warehouse/generation";
    private static final String ENDPOINT = "https://127.0.0.1:9000";
    private static final String REGION = "cn-hangzhou";
    private static final String AUTH = "fixture-internal-secret";

    @Test
    void admitsOnlyInstalledPrivateArtifactOwnerWithExactProviderRoute() throws Exception {
        var properties = Map.of("warehouse", "oss://bucket/warehouse",
                "native.storage.oss.endpoint", ENDPOINT,
                "native.storage.oss.region", REGION,
                "native.storage.oss.path-style-access", "true",
                "native.storage.oss.tls-enabled", "true",
                "native.storage.oss.access-key", "fixture-access",
                "native.storage.oss.secret-key", "fixture-secret");
        var declaration = new CatalogDeploymentResponse("lake", "lance", "deployment", 1,
                properties, Set.of("tenant"));
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName(declaration.catalogName())
                .setConnectorProvider(declaration.connectorProvider())
                .setCatalogRevision(declaration.catalogRevision()).setCatalogIncarnationId(declaration.catalogIncarnationId())
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration)).build();
        var location = ObjectLocation.forRoot(ArtifactStorageAuthorityContract.REVISION_PROFILE, StorageType.OSS,
                ROOT, ENDPOINT, REGION, Map.of(), Map.of("path-style-access", "true"));
        var authority = ArtifactStorageAuthority.newBuilder().setCatalog(catalog).setRootUri(ROOT)
                .setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS)
                .setExactRevisionScopeSha256(ByteString.copyFrom(
                        HexFormat.of().parseHex(location.revisionScopeSha256()))).build();
        var server = deploymentServer(declaration);
        String coordinator = "http://127.0.0.1:" + server.getAddress().getPort();
        try {
            var export = export(authority);
            var read = read(authority);
            ClassLoader loader = getClass().getClassLoader();
            try (var ordinary = WorkerCatalogRuntime.discover(coordinator, AUTH, loader, Optional.empty());
                 var privateOwner = WorkerCatalogRuntime.discoverTrainingArtifactQualification(
                         coordinator, AUTH, loader, Optional.empty())) {
                assertThrows(IllegalArgumentException.class, () -> WorkerNativeStorageTasks.prepare(export, ordinary));
                assertThrows(IllegalArgumentException.class, () -> WorkerNativeStorageTasks.prepare(read, ordinary));
                var writing = WorkerNativeStorageTasks.prepare(export, privateOwner);
                var reading = WorkerNativeStorageTasks.prepare(read, privateOwner);
                assertEquals(1, writing.getWorkerLocalStorageBindingsCount());
                assertEquals(writing.getWorkerLocalStorageBindingsList(), reading.getWorkerLocalStorageBindingsList());
                var storage = reading.getWorkerLocalStorageBindings(0);
                assertEquals(catalog, storage.getCatalog());
                assertEquals("tenant", storage.getTenantId());
                assertEquals("oss://bucket/warehouse", storage.getWarehouseUri());
                assertTrue(storage.hasOss());
                assertFalse(storage.hasS3());
                assertEquals(ENDPOINT, storage.getOss().getEndpoint());
                assertEquals("fixture-access", storage.getOss().getAccessKey());
                assertEquals(0, export.getWorkerLocalStorageBindingsCount());
                assertEquals(0, read.getWorkerLocalStorageBindingsCount());
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void localExportAndRangeReadUseOnlyTheOriginalCatalogWarehouse() throws Exception {
        var declaration = new CatalogDeploymentResponse("lake", "lance", "deployment", 1,
                Map.of("warehouse", "/datasets/lake"), Set.of("tenant"));
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogRevision(1).setCatalogIncarnationId("deployment")
                .setConfigurationFingerprint(CatalogDeploymentFingerprint.checksum(declaration));
        var authority = ArtifactStorageAuthority.newBuilder().setCatalog(catalog)
                .setRootUri("/datasets/lake/generation").build();
        var server = deploymentServer(declaration);
        try (var runtime = WorkerCatalogRuntime.discover("http://127.0.0.1:" + server.getAddress().getPort(),
                AUTH, getClass().getClassLoader(), Optional.empty())) {
            var write = WorkerNativeStorageTasks.prepare(export(authority), runtime);
            var direct = WorkerNativeStorageTasks.prepare(read(authority), runtime);
            assertEquals(1, write.getWorkerLocalStorageBindingsCount());
            assertEquals(write.getWorkerLocalStorageBindingsList(), direct.getWorkerLocalStorageBindingsList());
            var storage = direct.getWorkerLocalStorageBindings(0);
            assertEquals(catalog.build(), storage.getCatalog());
            assertEquals("tenant", storage.getTenantId());
            assertEquals("/datasets/lake", storage.getWarehouseUri());
            assertFalse(storage.hasS3() || storage.hasOss());
            var sibling = authority.toBuilder().setRootUri("/datasets/lake-other/generation").build();
            assertThrows(SecurityException.class, () -> WorkerNativeStorageTasks.prepare(export(sibling), runtime));
            assertThrows(SecurityException.class, () -> WorkerNativeStorageTasks.prepare(read(sibling), runtime));
        } finally {
            server.stop(0);
        }
    }

    private static SecurityContext security() {
        return SecurityContext.newBuilder().setTenantId("tenant").setPrincipal("trainer").build();
    }

    private static NamedStruct schema() {
        return NamedStruct.newBuilder().addNames("id").setStruct(Type.Struct.newBuilder()
                .setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                        .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))).build();
    }

    private static TaskRequest export(ArtifactStorageAuthority authority) {
        return TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_BACKGROUND_EXPORT)
                .setSecurity(security()).addOperatorBindings(OperatorBinding.newBuilder()
                        .setOutputArtifact(ArtifactWriteBinding.newBuilder().setArtifactType("TABULAR_EXPORT")
                                .setStagingUri(authority.getRootUri()).setStorageAuthority(authority)
                                .setTabularOutputCohort(TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1)
                                .setTabularOutputSchema(schema()))).build();
    }

    private static TaskRequest read(ArtifactStorageAuthority authority) {
        var source = schema();
        var original = ExactObjectRevisionRef.newBuilder().setProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS)
                .setScopeSha256(authority.getExactRevisionScopeSha256())
                .setObjectKey("warehouse/generation/artifact.arrow").setVersionId("original-version").setSizeBytes(64);
        var object = ArtifactObject.newBuilder().setObjectId("artifact").setSourceObjectId("unit")
                .setOpaqueUri(authority.getRootUri() + "/artifact.arrow").setSizeBytes(64).setRowCount(2).setObjectRole("TABULAR_DATA")
                .setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_WORK_UNIT)
                .setChecksum(ProtocolChecksums.sha256(ByteString.copyFromUtf8("fixture")));
        if (ArtifactStorageAuthorityContract.isOssCandidate(authority)) object.setExactRevision(original);
        var detail = TrainingReadDetail.newBuilder().setReadId("read").setPlanNodeId("node").setGeneration("g")
                .setManifestSha256(ByteString.copyFrom(new byte[32]))
                .setSchemaSha256(ProtocolChecksums.sha256(source.toByteString()).getDigest())
                .setSourceSchema(source).setOutputSchema(source).addProjection("id")
                .setSplitRowCount(2).setRangeStart(0).setRangeStop(2).setStorageAuthority(authority)
                .setFormat(BuiltInCapabilityCatalog.tabularExportFormat())
                .addObjectRanges(TrainingReadObjectRange.newBuilder().setObject(object).setStartRow(0).setStopRow(2));
        var carrier = Any.pack(RelationDetailEnvelope.newBuilder().setSchemaVersion(1).setTrainingRead(detail).build());
        var plan = Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                .addNames("id").setInput(Rel.newBuilder().setExtensionLeaf(
                        ExtensionLeafRel.newBuilder().setDetail(carrier))))).build();
        var request = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_READ).setSecurity(security())
                .setSubstraitPlan(plan.toByteString());
        request.getExecutionOptionsBuilder().setDirectResultOutput(true);
        return request.build();
    }

    private static HttpServer deploymentServer(CatalogDeploymentResponse declaration) throws IOException {
        byte[] payload = JsonMapperFactory.create().writeValueAsBytes(declaration);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/internal/catalog-deployments/" + declaration.catalogName(), exchange -> {
            try (exchange) {
                if (!("Bearer " + AUTH).equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                exchange.sendResponseHeaders(200, payload.length);
                exchange.getResponseBody().write(payload);
            }
        });
        server.start();
        return server;
    }
}
