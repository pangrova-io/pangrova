package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.TaskRequest;
import java.util.HashMap;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NativeObjectStoreBindingFactoryTest {
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setCatalogRevision(3).setCatalogIncarnationId("deployment-a")
            .setConnectorProvider("lance").build();

    @Test void rawLocalNamesAndEncodedFileUrisResolveToTheSameScopedPath() {
        String root = "/data/warehouse 中文\"";
        String location = root + "/Orders.中文\"; select/tag/tag-release";
        var binding = NativeObjectStoreBindingFactory.create(CATALOG, "tenant-a", Map.of("warehouse", root));
        NativeObjectStoreBindingFactory.requireLocation(binding, location);
        NativeObjectStoreBindingFactory.requireLocation(binding, java.nio.file.Path.of(location).toUri().toString());
        var uriBinding = NativeObjectStoreBindingFactory.create(CATALOG, "tenant-a",
                Map.of("warehouse", java.nio.file.Path.of(root).toUri().toString()));
        NativeObjectStoreBindingFactory.requireLocation(uriBinding, location);
        assertThrows(SecurityException.class,
                () -> NativeObjectStoreBindingFactory.requireLocation(binding, root + "-other/table"));
        assertThrows(IllegalArgumentException.class,
                () -> NativeObjectStoreBindingFactory.requireLocation(binding, root + "/../outside/tag"));
    }

    @Test void localWarehouseRequiresAnExactNormalizedDescendant() {
        var binding = NativeObjectStoreBindingFactory.create(CATALOG, "tenant-a", Map.of("warehouse", "/data/foo"));
        NativeObjectStoreBindingFactory.requireLocation(binding, "/data/foo/table.lance");
        assertFalse(binding.hasS3());
        assertThrows(SecurityException.class,
                () -> NativeObjectStoreBindingFactory.requireLocation(binding, "/data/foobar/table.lance"));
        assertThrows(SecurityException.class,
                () -> NativeObjectStoreBindingFactory.requireLocation(binding, "/data/foo"));
        assertThrows(IllegalArgumentException.class,
                () -> NativeObjectStoreBindingFactory.requireLocation(binding, "/data/foo/../other/table.lance"));
        assertThrows(IllegalArgumentException.class,
                () -> NativeObjectStoreBindingFactory.requireLocation(binding, "/data/foo/%2e%2e/table.lance"));
        assertThrows(IllegalArgumentException.class,
                () -> NativeObjectStoreBindingFactory.requireLocation(binding, "file://remote/data/foo/table.lance"));
        NativeObjectStoreBindingFactory.requireLocation(binding, "file:/data/foo/table.lance");
        NativeObjectStoreBindingFactory.requireLocation(binding, "file:///data/foo/table.lance");
        var fileBinding = NativeObjectStoreBindingFactory.create(CATALOG, "tenant-a", Map.of("warehouse", "file:/data/foo"));
        NativeObjectStoreBindingFactory.requireLocation(fileBinding, "/data/foo/table.lance");
        assertThrows(IllegalArgumentException.class,
                () -> NativeObjectStoreBindingFactory.requireLocation(binding, "file:/data/foo/%2fescape"));
    }

    @Test void s3SettingsComeOnlyFromResolvedCatalogAndFailClosed() {
        var properties = s3Properties();
        var binding = NativeObjectStoreBindingFactory.create(CATALOG, "tenant-a", properties);
        NativeObjectStoreBindingFactory.requireLocation(binding, "s3://bucket/warehouse/table.lance");
        assertEquals(CATALOG, binding.getCatalog());
        assertEquals("tenant-a", binding.getTenantId());
        assertEquals("http://minio.example.invalid:9000", binding.getS3().getEndpoint());
        assertEquals("catalog-access", binding.getS3().getAccessKey());
        assertEquals("catalog-secret", binding.getS3().getSecretKey());
        assertTrue(binding.getS3().getPathStyleAccess());
        assertFalse(binding.getS3().getTlsEnabled());
        assertThrows(SecurityException.class,
                () -> NativeObjectStoreBindingFactory.requireLocation(binding, "s3://other/warehouse/table.lance"));
        var missing = s3Properties();
        missing.remove("native.storage.s3.secret-key");
        assertThrows(IllegalArgumentException.class,
                () -> NativeObjectStoreBindingFactory.create(CATALOG, "tenant-a", missing));
        var inconsistent = s3Properties();
        inconsistent.put("native.storage.s3.tls-enabled", "true");
        assertThrows(IllegalArgumentException.class,
                () -> NativeObjectStoreBindingFactory.create(CATALOG, "tenant-a", inconsistent));
    }

    @Test void ossCandidateRetainsProviderIdentityAndCannotEnterUnqualifiedDispatch() throws Exception {
        var properties = new HashMap<>(Map.of("warehouse", "oss://bucket/warehouse",
                "native.storage.oss.endpoint", "https://oss-cn-hangzhou.aliyuncs.com",
                "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.path-style-access", "false",
                "native.storage.oss.tls-enabled", "true",
                "native.storage.oss.access-key", "oss-access",
                "native.storage.oss.secret-key", "oss-secret",
                "native.storage.oss.security-token", "oss-token"));
        var candidate = NativeObjectStoreBindingFactory.createOssCandidate(CATALOG, "tenant-a", properties);
        var roundTrip = ObjectStoreExecutionBinding.parseFrom(candidate.toByteArray());
        assertEquals(candidate, roundTrip);
        assertTrue(roundTrip.hasOss());
        assertFalse(roundTrip.hasS3());
        assertEquals("cn-hangzhou", roundTrip.getOss().getRegion());
        assertEquals("oss-token", roundTrip.getOss().getSecurityToken());
        NativeObjectStoreBindingFactory.requireLocation(roundTrip, "oss://bucket/warehouse/table.lance");
        assertThrows(SecurityException.class, () -> NativeObjectStoreBindingFactory.requireLocation(
                roundTrip, "s3://bucket/warehouse/table.lance"));
        assertThrows(SecurityException.class, () -> NativeObjectStoreBindingFactory.requireLocation(
                roundTrip, "oss://other/warehouse/table.lance"));
        assertThrows(IllegalArgumentException.class, () -> NativeObjectStoreBindingFactory.create(
                CATALOG, "tenant-a", properties));
        assertThrows(IllegalArgumentException.class, () -> NativeObjectStoreBindingFactory.requireLocation(
                roundTrip.toBuilder().setS3(NativeObjectStoreBindingFactory.create(CATALOG, "tenant-a",
                        s3Properties()).getS3()).build(), "oss://bucket/warehouse/table.lance"));
        properties.remove("native.storage.oss.secret-key");
        assertThrows(IllegalArgumentException.class, () -> NativeObjectStoreBindingFactory.createOssCandidate(
                CATALOG, "tenant-a", properties));
    }

    @Test void networkTaskCannotSupplyWorkerLocalSecrets() {
        var request = TaskRequest.newBuilder().addWorkerLocalStorageBindings(
                ObjectStoreExecutionBinding.newBuilder().setTenantId("tenant-a")).build();
        assertThrows(SecurityException.class, () -> WorkerNativeStorageTasks.prepare(request, null));
        var ordinary = TaskRequest.newBuilder().build();
        assertEquals(ordinary, WorkerNativeStorageTasks.prepare(ordinary, null));
    }

    @Test void artifactOutputRequiresResolvedCatalogAndExactVersionCapableAuthority() {
        var authority = org.pangrova.protocol.v2.ArtifactStorageAuthority.newBuilder()
                .setCatalog(CATALOG.toBuilder().setConfigurationFingerprint(
                        org.pangrova.protocol.checksum.ProtocolChecksums.sha256(com.google.protobuf.ByteString.EMPTY)))
                .setRootUri("s3://bucket/warehouse/generation")
                .setRequireS3Version(true);
        var output = org.pangrova.protocol.v2.ArtifactWriteBinding.newBuilder()
                .setStagingUri(authority.getRootUri()).setStorageAuthority(authority);
        var request = TaskRequest.newBuilder().addOperatorBindings(
                org.pangrova.protocol.v2.OperatorBinding.newBuilder().setOutputArtifact(output)).build();
        // No ambient default credentials are allowed as a fallback.
        assertThrows(IllegalStateException.class, () -> WorkerNativeStorageTasks.prepare(request, null));
        output.setStorageAuthority(authority.setRequireS3Version(false));
        var unsupported = request.toBuilder().setOperatorBindings(0,
                org.pangrova.protocol.v2.OperatorBinding.newBuilder().setOutputArtifact(output)).build();
        assertThrows(IllegalArgumentException.class, () -> WorkerNativeStorageTasks.prepare(unsupported, null));
    }

    private static HashMap<String, String> s3Properties() {
        return new HashMap<>(Map.of("warehouse", "s3://bucket/warehouse",
                "native.storage.s3.endpoint", "http://minio.example.invalid:9000",
                "native.storage.s3.region", "test-region", "native.storage.s3.path-style-access", "true",
                "native.storage.s3.tls-enabled", "false", "native.storage.s3.access-key", "catalog-access",
                "native.storage.s3.secret-key", "catalog-secret"));
    }
}
