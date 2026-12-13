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

class NativeStorageScopeResolverTest {
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setCatalogRevision(3).setCatalogIncarnationId("deployment-a")
            .setConnectorProvider("lance").build();

    @Test void rawLocalNamesAndEncodedFileUrisResolveToTheSameScopedPath() {
        String root = "/data/warehouse 中文\"";
        String location = root + "/Orders.中文\"; select/tag/tag-release";
        var binding = NativeStorageScopeResolver.create(CATALOG, "tenant-a", Map.of("warehouse", root));
        NativeStorageScopeResolver.requireLocation(binding, location);
        NativeStorageScopeResolver.requireLocation(binding, java.nio.file.Path.of(location).toUri().toString());
        var uriBinding = NativeStorageScopeResolver.create(CATALOG, "tenant-a",
                Map.of("warehouse", java.nio.file.Path.of(root).toUri().toString()));
        NativeStorageScopeResolver.requireLocation(uriBinding, location);
        assertThrows(SecurityException.class,
                () -> NativeStorageScopeResolver.requireLocation(binding, root + "-other/table"));
        assertThrows(IllegalArgumentException.class,
                () -> NativeStorageScopeResolver.requireLocation(binding, root + "/../outside/tag"));
    }

    @Test void localWarehouseRequiresAnExactNormalizedDescendant() {
        var binding = NativeStorageScopeResolver.create(CATALOG, "tenant-a", Map.of("warehouse", "/data/foo"));
        NativeStorageScopeResolver.requireLocation(binding, "/data/foo/table.lance");
        assertFalse(binding.hasS3());
        assertThrows(SecurityException.class,
                () -> NativeStorageScopeResolver.requireLocation(binding, "/data/foobar/table.lance"));
        assertThrows(SecurityException.class,
                () -> NativeStorageScopeResolver.requireLocation(binding, "/data/foo"));
        assertThrows(IllegalArgumentException.class,
                () -> NativeStorageScopeResolver.requireLocation(binding, "/data/foo/../other/table.lance"));
        assertThrows(IllegalArgumentException.class,
                () -> NativeStorageScopeResolver.requireLocation(binding, "/data/foo/%2e%2e/table.lance"));
        assertThrows(IllegalArgumentException.class,
                () -> NativeStorageScopeResolver.requireLocation(binding, "file://remote/data/foo/table.lance"));
        NativeStorageScopeResolver.requireLocation(binding, "file:/data/foo/table.lance");
        NativeStorageScopeResolver.requireLocation(binding, "file:///data/foo/table.lance");
        var fileBinding = NativeStorageScopeResolver.create(CATALOG, "tenant-a", Map.of("warehouse", "file:/data/foo"));
        NativeStorageScopeResolver.requireLocation(fileBinding, "/data/foo/table.lance");
        assertThrows(IllegalArgumentException.class,
                () -> NativeStorageScopeResolver.requireLocation(binding, "file:/data/foo/%2fescape"));
    }

    @Test void s3SettingsComeOnlyFromResolvedCatalogAndFailClosed() {
        var properties = s3Properties();
        var binding = NativeStorageScopeResolver.create(CATALOG, "tenant-a", properties);
        NativeStorageScopeResolver.requireLocation(binding, "s3://bucket/warehouse/table.lance");
        assertEquals(CATALOG, binding.getCatalog());
        assertEquals("tenant-a", binding.getTenantId());
        assertEquals("http://minio.example.invalid:9000", binding.getS3().getEndpoint());
        assertEquals("catalog-access", binding.getS3().getAccessKey());
        assertEquals("catalog-secret", binding.getS3().getSecretKey());
        assertTrue(binding.getS3().getPathStyleAccess());
        assertFalse(binding.getS3().getTlsEnabled());
        assertThrows(SecurityException.class,
                () -> NativeStorageScopeResolver.requireLocation(binding, "s3://other/warehouse/table.lance"));
        var missing = s3Properties();
        missing.remove("native.storage.s3.secret-key");
        assertThrows(IllegalArgumentException.class,
                () -> NativeStorageScopeResolver.create(CATALOG, "tenant-a", missing));
        var inconsistent = s3Properties();
        inconsistent.put("native.storage.s3.tls-enabled", "true");
        assertThrows(IllegalArgumentException.class,
                () -> NativeStorageScopeResolver.create(CATALOG, "tenant-a", inconsistent));
    }

    @Test void ossCandidateRetainsProviderIdentityAndCannotEnterUnqualifiedDispatch() throws Exception {
        var properties = ossProperties();
        var candidate = NativeStorageScopeResolver.createOssCandidate(CATALOG, "tenant-a", properties);
        var roundTrip = ObjectStoreExecutionBinding.parseFrom(candidate.toByteArray());
        assertEquals(candidate, roundTrip);
        assertTrue(roundTrip.hasOss());
        assertFalse(roundTrip.hasS3());
        assertEquals("cn-hangzhou", roundTrip.getOss().getRegion());
        assertEquals("oss-token", roundTrip.getOss().getSecurityToken());
        NativeStorageScopeResolver.requireLocation(roundTrip, "oss://bucket/warehouse/table.lance");
        assertThrows(SecurityException.class, () -> NativeStorageScopeResolver.requireLocation(
                roundTrip, "s3://bucket/warehouse/table.lance"));
        assertThrows(SecurityException.class, () -> NativeStorageScopeResolver.requireLocation(
                roundTrip, "oss://other/warehouse/table.lance"));
        assertThrows(IllegalArgumentException.class, () -> NativeStorageScopeResolver.create(
                CATALOG, "tenant-a", properties));
        assertThrows(IllegalArgumentException.class, () -> NativeStorageScopeResolver.requireLocation(
                roundTrip.toBuilder().setS3(NativeStorageScopeResolver.create(CATALOG, "tenant-a",
                        s3Properties()).getS3()).build(), "oss://bucket/warehouse/table.lance"));
        properties.remove("native.storage.oss.secret-key");
        assertThrows(IllegalArgumentException.class, () -> NativeStorageScopeResolver.createOssCandidate(
                CATALOG, "tenant-a", properties));
    }

    private static HashMap<String, String> ossProperties() {
        return new HashMap<>(Map.of("warehouse", "oss://bucket/warehouse",
                "native.storage.oss.endpoint", "https://oss-cn-hangzhou.aliyuncs.com",
                "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.path-style-access", "false",
                "native.storage.oss.tls-enabled", "true",
                "native.storage.oss.access-key", "oss-access",
                "native.storage.oss.secret-key", "oss-secret",
                "native.storage.oss.security-token", "oss-token"));
    }

    @Test void pinnedOriginalCreateUsesCatalogSseAndScopeOnTheWire() throws Exception {
        var raw = ossProperties();
        String dataset = "oss://bucket/warehouse/db/table";
        for (String encryption : java.util.List.of("AES256", "KMS")) {
            raw.put("native.storage.oss.sse-type", encryption);
            String key = "KMS".equals(encryption) ? "tenant-key-42" : "";
            if (!key.isEmpty()) raw.put("native.storage.oss.sse-kms-key-id", key);
            var resolved = new HashMap<>(raw);
            resolved.put("native.storage.oss.security-token", "fresh");
            var storage = NativeStorageScopeResolver.ordinaryOssWrite(CATALOG, "tenant-a", dataset, raw, resolved);
            var policy = ObjectStoreExecutionBinding.parseFrom(storage.toByteArray()).getOrdinaryOssWritePolicy();
            assertEquals(encryption, policy.getServerSideEncryption().name());
            assertEquals(key, policy.getKmsKeyId());
            var original = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                    org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                    org.pangrova.common.enums.StorageType.OSS, dataset, raw.get("native.storage.oss.endpoint"),
                    "cn-hangzhou", Map.of(), Map.of("path-style-access", "false", "sse-type", encryption,
                            "sse-kms-key-id", key));
            assertEquals(original.revisionScopeSha256(),
                    java.util.HexFormat.of().formatHex(policy.getScopeSha256().toByteArray()));
        }
    }

    @Test void originalAcceptedOssBlobReadProjectsIndependentAesAndKmsScope() throws Exception {
        String dataset = "oss://bucket/warehouse/db/table";
        var request = com.google.protobuf.ByteString.copyFrom(new byte[32]);
        for (String encryption : java.util.List.of("AES256", "KMS")) {
            var raw = ossProperties();
            raw.put("native.storage.oss.sse-type", encryption);
            String key = "KMS".equals(encryption) ? "tenant-key-42" : "";
            if (!key.isEmpty()) raw.put("native.storage.oss.sse-kms-key-id", key);
            var resolved = new HashMap<>(raw);
            resolved.put("native.storage.oss.security-token", "fresh");
            var original = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                    org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                    org.pangrova.common.enums.StorageType.OSS, dataset, raw.get("native.storage.oss.endpoint"),
                    "cn-hangzhou", Map.of(), Map.of("path-style-access", "false", "sse-type", encryption,
                            "sse-kms-key-id", key));
            var scope = com.google.protobuf.ByteString.copyFrom(
                    java.util.HexFormat.of().parseHex(original.revisionScopeSha256()));
            var storage = NativeStorageScopeResolver.originalOssBlobRead(
                    CATALOG, "tenant-a", dataset, scope, request, raw, resolved);
            var reopened = ObjectStoreExecutionBinding.parseFrom(storage.toByteArray());
            assertTrue(reopened.hasOss());
            assertFalse(reopened.hasOrdinaryOssWritePolicy());
            var read = reopened.getQualifiedLanceOssBlobRead();
            assertEquals(scope, read.getScopeSha256());
            assertEquals(request, read.getRequestSha256());
            assertEquals(encryption, read.getServerSideEncryption().name());
            assertEquals(key, read.getKmsKeyId());
            var selected = NativeStorageScopeResolver.originalOssSelectedRead(
                    CATALOG, "tenant-a", dataset, scope, request, true, raw, resolved);
            assertTrue(selected.hasOss());
            assertFalse(selected.hasQualifiedLanceOssBlobRead());
            assertFalse(selected.hasOrdinaryOssWritePolicy());
            var metadata = selected.getQualifiedLanceOssSelectedRead();
            assertTrue(metadata.hasMetadataRequestSha256());
            assertFalse(metadata.hasTaskSha256());
            assertEquals(request, metadata.getMetadataRequestSha256());
            assertEquals(scope, metadata.getScopeSha256());
            assertEquals(encryption, metadata.getServerSideEncryption().name());
            assertEquals(key, metadata.getKmsKeyId());
            var task = NativeStorageScopeResolver.originalOssSelectedRead(
                    CATALOG, "tenant-a", dataset, scope, request, false, raw, resolved).getQualifiedLanceOssSelectedRead();
            assertTrue(task.hasTaskSha256());
            assertFalse(task.hasMetadataRequestSha256());
        }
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
