package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.DeleteFileDetail;
import org.pangrova.protocol.v2.DeleteFileType;
import org.pangrova.protocol.v2.ExternalIcebergReadRegistration;
import org.pangrova.protocol.v2.IcebergEqualityDependency;
import org.pangrova.protocol.v2.IcebergEqualityPhysicalField;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.OssExecutionSettings;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.PaimonAcceptedSnapshotMetadata;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SystemTableSplitDetail;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.TaskRequest;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NativeStorageScopeResolverTest {
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setCatalogRevision(3).setCatalogIncarnationId("deployment-a")
            .setConnectorProvider("lance").build();

    @Test
    void externalMixedReadReconstructsOnlyTheOriginalTlsOssScope() {
        String root = "oss://external-bucket/root";
        String table = root + "/table";
        String prefix = "external.storage.oss.";
        var raw = new HashMap<>(Map.of(
                "external_read_root", root,
                "warehouse", "s3://managed-bucket/managed",
                prefix + "endpoint", "https://oss-cn-hangzhou.aliyuncs.com",
                prefix + "region", "cn-hangzhou",
                prefix + "tls-enabled", "true",
                prefix + "path-style-access", "true",
                prefix + "access-key", "${ENV:external-access}",
                prefix + "secret-key", "${ENV:external-secret}",
                prefix + "security-token", "${ENV:external-token}",
                "native.storage.s3.access-key", "${ENV:managed-write}"));
        var sealed = sealedExternalMixed(raw, root, table);
        var original = externalTask(sealed);
        var route = ExternalIcebergOssReadRoute.requireOriginal(original, sealed, raw);
        var refs = CatalogStorageRoutingContract.externalOssCredentialReferences(raw);
        assertEquals(Map.of("access-key-id", "${ENV:external-access}", "secret-access-key", "${ENV:external-secret}",
                "session-token", "${ENV:external-token}"), refs);
        var storage = route.project(sealed.getCatalog(), original.getSecurity().getTenantId(),
                Map.of("access-key-id", "external-key", "secret-access-key", "external-secret",
                        "session-token", "external-token"));
        assertEquals(root, storage.getWarehouseUri());
        assertEquals(sealed.getCatalog(), storage.getCatalog());
        assertEquals("tenant-a", storage.getTenantId());
        assertTrue(storage.getOss().getTlsEnabled());
        assertEquals(OssExecutionSettings.AddressingMode.ADDRESSING_MODE_PATH_STYLE,
                storage.getOss().getAddressingMode());
        assertEquals("external-token", storage.getOss().getSecurityToken());
        assertFalse(storage.hasS3());
        assertFalse(storage.hasOrdinaryOssWritePolicy());
        assertFalse(storage.hasQualifiedIcebergEqualityRead());

        var changed = sealed.toBuilder();
        changed.getExactSourceRevisionBuilder().setVersionId("later-data");
        assertThrows(IllegalArgumentException.class, () -> ExternalIcebergOssReadRoute.requireOriginal(
                externalTask(changed.build()), changed.build(), raw));
        var edited = sealed.toBuilder();
        edited.getFileDetailBuilder().getIcebergBuilder().getDeleteFilesBuilder(1)
                .getPositionDependencyBuilder().getOriginalRevisionBuilder().setVersionId("later-position");
        assertThrows(IllegalArgumentException.class, () -> ExternalIcebergOssReadRoute.requireOriginal(
                externalTask(edited.build()), edited.build(), raw));

        var wrongOrigin = new HashMap<>(raw);
        wrongOrigin.put(prefix + "endpoint", "https://another-oss.example.com");
        assertThrows(RuntimeException.class,
                () -> ExternalIcebergOssReadRoute.requireOriginal(original, sealed, wrongOrigin));
        var wrongRoot = new HashMap<>(raw);
        wrongRoot.put("external_read_root", root + "/");
        assertThrows(SecurityException.class,
                () -> ExternalIcebergOssReadRoute.requireOriginal(original, sealed, wrongRoot));
        var insecure = new HashMap<>(raw);
        insecure.put(prefix + "endpoint", "http://oss-cn-hangzhou.aliyuncs.com");
        insecure.put(prefix + "tls-enabled", "false");
        assertThrows(SecurityException.class,
                () -> ExternalIcebergOssReadRoute.requireOriginal(original, sealed, insecure));
        var literalCredential = new HashMap<>(raw);
        literalCredential.put(prefix + "secret-key", "a-literal-not-an-original-reference");
        assertThrows(IllegalArgumentException.class,
                () -> CatalogStorageRoutingContract.externalOssCredentialReferences(literalCredential));
    }

    private static TaskRequest externalTask(DataSplit split) {
        return TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_READ).addSplits(split)
                .setSecurity(SecurityContext.newBuilder().setTenantId("tenant-a").setPrincipal("alice")).build();
    }

    private static DataSplit sealedExternalMixed(Map<String, String> raw, String root, String table) {
        var route = CatalogStorageRoutingContract.externalOssMetadataRoute(raw);
        var location = ObjectLocation.forRoot("external-table-metadata-observation-v1", StorageType.OSS, root,
                route.endpoint(), route.region(), Map.of(), route.options());
        String scope = location.revisionScopeSha256();
        long size = 200;
        String dataUri = table + "/data.parquet";
        var receipt = new ExactObjectRevision(StorageType.OSS, scope, "root/table/data.parquet", "original-data", size);
        var equality = new ExactObjectRevision(StorageType.OSS, scope, "root/table/equality.parquet",
                "original-equality", size);
        var position = new ExactObjectRevision(StorageType.OSS, scope, "root/table/position.parquet",
                "original-position", size);
        var file = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", "lake.db.table", "11", dataUri, dataUri, 0, size, Map.of(),
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                        .setIceberg(IcebergSplitDetail.newBuilder()
                                .setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                                .setSnapshotId(11).setDataSequenceNumber(1).setDataFileSizeBytes(size)).build()));
        var catalog = CATALOG.toBuilder().setConnectorProvider("iceberg").setConfigurationFingerprint(
                org.pangrova.protocol.checksum.ProtocolChecksums.sha256("fixture".getBytes(
                        java.nio.charset.StandardCharsets.UTF_8)));
        var base = ExactSourceReadContract.attachIceberg(file.toBuilder().setCatalog(catalog).build(), receipt, table);
        var equalityFile = DeleteFileDetail.newBuilder().setDeleteType(DeleteFileType.DELETE_FILE_TYPE_EQUALITY)
                .setOpaqueLocation(table + "/equality.parquet").setFileSize(size).setDataSequenceNumber(2)
                .addEqualityFieldIds(7).addEqualityFields("id")
                .setEqualityDependency(IcebergEqualityDependency.newBuilder()
                        .setOriginalRevision(ObjectRevisionCodec.encode(equality))
                        .setContentSha256(ByteString.copyFrom(new byte[32]))
                        .addFields(IcebergEqualityPhysicalField.newBuilder().setFieldId(7)
                                .setDataColumn("id").setDeleteColumn("id"))).build();
        var positionFile = DeleteFileDetail.newBuilder().setDeleteType(DeleteFileType.DELETE_FILE_TYPE_POSITION)
                .setOpaqueLocation(table + "/position.parquet").setRecordCount(1).setFileSize(size)
                .setDataSequenceNumber(2);
        positionFile.getPositionDependencyBuilder().setOriginalRevision(ObjectRevisionCodec.encode(position))
                .setContentSha256(ByteString.copyFrom(new byte[32])).setDataRecordCount(5);
        return ExactSourceReadContract.sealExternalIcebergMixedCandidate(base,
                List.of(equalityFile, positionFile.build()), ExternalIcebergReadRegistration.newBuilder()
                        .setExternalRoot(root).setRegistrationId("fixture")
                        .setRegistrationSha256(ByteString.copyFrom(new byte[32])).build());
    }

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

    @Test void ossScalarReadProjectsOneExclusiveProofAndBindsItsOriginalKmsScope() {
        var raw = ossProperties();
        raw.put("native.storage.oss.sse-type", "KMS");
        raw.put("native.storage.oss.sse-kms-key-id", "tenant-key");
        String dataset = "oss://bucket/warehouse/db/table";
        var route = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                org.pangrova.common.enums.StorageType.OSS, dataset, raw.get("native.storage.oss.endpoint"),
                "cn-hangzhou", Map.of(), Map.of("path-style-access", "false", "sse-type", "KMS",
                        "sse-kms-key-id", "tenant-key"));
        var scope = com.google.protobuf.ByteString.copyFrom(
                java.util.HexFormat.of().parseHex(route.revisionScopeSha256()));
        var source = org.pangrova.protocol.v2.AcceptedSourceSnapshotRef.newBuilder().setCatalog(CATALOG)
                .setTenantId("tenant-a").setDatasetUri(dataset).setExactRevisionScopeSha256(scope).build();
        var digest = com.google.protobuf.ByteString.copyFrom(new byte[32]);
        var plan = org.pangrova.protocol.v2.QualifiedLanceScalarRead.newBuilder()
                .setExactContributors(1).setMetadataRequestSha256(digest).build();
        var task = plan.toBuilder().clearMetadataRequestSha256()
                .setTaskSha256(digest).setSelectionSha256(digest).build();
        for (var proof : java.util.List.of(plan, task)) {
            var storage = NativeStorageScopeResolver.originalOssScalarRead(source, proof, raw, raw);
            assertTrue(storage.hasOss());
            assertFalse(storage.hasQualifiedLanceOssSelectedRead());
            assertFalse(storage.hasOrdinaryOssWritePolicy());
            var read = storage.getQualifiedLanceScalarRead();
            assertEquals(scope, read.getScopeSha256());
            assertEquals("tenant-key", read.getKmsKeyId());
            assertEquals("KMS", read.getServerSideEncryption().name());
            assertEquals(proof, read.toBuilder().clearScopeSha256().clearServerSideEncryption()
                    .clearKmsKeyId().build());
        }
        for (var invalid : java.util.List.of(plan.toBuilder().setTaskSha256(digest).build(),
                task.toBuilder().setExactContributors(2).build(), task.toBuilder().setExactResidual(true).build(),
                task.toBuilder().clearSelectionSha256().build(), task.toBuilder().setScopeSha256(scope).build())) {
            assertThrows(IllegalArgumentException.class, () ->
                    NativeStorageScopeResolver.originalOssScalarRead(source, invalid, raw, raw));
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
            var proof = org.pangrova.protocol.v2.QualifiedLanceRetainedBlobResult.newBuilder()
                    .setTaskSha256(request).setDetailSha256(request).setDatasetManifestSha256(request)
                    .setExactRevisionScopeSha256(scope).build();
            var qualified = NativeStorageScopeResolver.retainedOssBlobResult(
                    CATALOG, "tenant-a", dataset, proof, "signed-worker", raw, resolved);
            var result = ObjectStoreExecutionBinding.parseFrom(qualified.toByteArray());
            assertTrue(result.hasOss());
            assertFalse(result.hasOrdinaryOssWritePolicy());
            assertFalse(result.hasQualifiedLanceOssBlobRead());
            var resultProof = result.getQualifiedLanceRetainedBlobResult();
            assertEquals(encryption, resultProof.getOssReadScope().getServerSideEncryption().name());
            assertEquals(key, resultProof.getOssReadScope().getKmsKeyId());
            assertEquals("signed-worker", resultProof.getOssReadScope().getEnrolledWorkerId());
            assertEquals(proof, resultProof.toBuilder().clearOssReadScope().build());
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

    @Test void directAndMergeVectorsRequireTheSameLivePaimonWarehouse() {
        var catalog = CATALOG.toBuilder().setConnectorProvider("paimon").build();
        var storage = NativeStorageScopeResolver.create(catalog, "tenant-a", s3Properties());
        var split = DataSplit.newBuilder().setConnectorId("paimon").setCatalog(catalog)
                .setOpaqueLocation("s3://bucket/warehouse/data.parquet");
        var detail = split.getFileDetailBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET);
        var direct = detail.getPhysicalFileScanBuilder().getDeletionVectorBuilder();
        var member = detail.getPaimonBuilder().addLsmLevelsBuilder().addFilesBuilder()
                .setOpaqueLocation("s3://bucket/warehouse/level.parquet").getScanBuilder().getDeletionVectorBuilder();
        direct.setOpaqueLocation("s3://bucket/warehouse/primary.dv");
        member.setOpaqueLocation("s3://bucket/warehouse/level.dv");
        try (var lease = new CatalogControlLease(() -> {}, storage)) {
            WorkerNativeStorageTasks.requirePhysicalFiles(split.build(), lease);
            direct.setOpaqueLocation("s3://bucket/warehouse-other/primary.dv");
            assertThrows(SecurityException.class, () -> WorkerNativeStorageTasks.requirePhysicalFiles(split.build(), lease));
            direct.setOpaqueLocation("s3://bucket/warehouse/primary.dv");
            member.setOpaqueLocation("s3://other/warehouse/level.dv");
            assertThrows(SecurityException.class, () -> WorkerNativeStorageTasks.requirePhysicalFiles(split.build(), lease));
        }
    }

    @Test void acceptedPaimonMetadataRedeemsOnlyTheOriginalTableRoot() {
        var split = acceptedPaimonMetadata("tenant-a", "s3://bucket/warehouse/orders");
        var request = acceptedPaimonRequest(split);
        var binding = NativeStorageScopeResolver.create(split.getCatalog(), "tenant-a", s3Properties());
        try (var lease = new CatalogControlLease(() -> {}, binding)) {
            CanonicalTaskRequests.requireTaskReadersSupported(request);
            WorkerNativeStorageTasks.requirePaimonMetadataLocation(request, split, lease);
            assertThrows(IllegalArgumentException.class, () -> lease.requireDatasetLocation(split.getOpaqueLocation()));
            var outside = acceptedPaimonMetadata("tenant-a", "s3://bucket/warehouse-other/orders");
            assertThrows(SecurityException.class,
                    () -> WorkerNativeStorageTasks.requirePaimonMetadataLocation(acceptedPaimonRequest(outside),
                            outside, lease));
            var wrongTenant = acceptedPaimonMetadata("tenant-b", "s3://bucket/warehouse/orders");
            assertThrows(IllegalArgumentException.class,
                    () -> WorkerNativeStorageTasks.requirePaimonMetadataLocation(acceptedPaimonRequest(wrongTenant),
                            wrongTenant, lease));
        }
    }

    @Test void acceptedPaimonMetadataRejectsAnotherTaskOrAnAlteredReceipt() {
        var split = acceptedPaimonMetadata("tenant-a", "s3://bucket/warehouse/orders");
        var request = acceptedPaimonRequest(split);
        assertThrows(IllegalArgumentException.class, () -> CanonicalTaskRequests.requireTaskReadersSupported(
                request.toBuilder().setTaskKind(TaskKind.TASK_KIND_BACKGROUND_EXPORT).build()));
        var wrong = split.toBuilder();
        wrong.getFileDetailBuilder().getSystemTableBuilder().getPaimonAcceptedSnapshotBuilder()
                .setSnapshotJson(ByteString.copyFromUtf8("xx"));
        assertThrows(IllegalArgumentException.class, () -> CanonicalTaskRequests.requireTaskReadersSupported(
                acceptedPaimonRequest(wrong.build())));
        wrong.getFileDetailBuilder().getSystemTableBuilder()
                .setKind(SystemTableSplitDetail.Kind.PAIMON_SNAPSHOTS);
        assertThrows(IllegalArgumentException.class, () -> CanonicalTaskRequests.requireTaskReadersSupported(
                acceptedPaimonRequest(wrong.build())));
        var storage = NativeStorageScopeResolver.create(split.getCatalog(), "tenant-a", s3Properties());
        var differentlyResolved = storage.toBuilder().setCatalog(split.getCatalog().toBuilder()
                .setCatalogRevision(split.getCatalog().getCatalogRevision() + 1)).build();
        try (var lease = new CatalogControlLease(() -> {}, differentlyResolved)) {
            assertThrows(SecurityException.class,
                    () -> WorkerNativeStorageTasks.requirePaimonMetadataLocation(request, split, lease));
        }
    }

    @Test void acceptedPaimonMetadataEnforcesOneAggregateBudget() {
        var json = "{}" + " ".repeat(2 * 1024 * 1024);
        var split = acceptedPaimonMetadata("tenant-a", "s3://bucket/warehouse/orders",
                json.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        var original = acceptedPaimonRequest(split);
        CanonicalTaskRequests.requireTaskReadersSupported(original);
        assertThrows(IllegalArgumentException.class, () -> CanonicalTaskRequests.requireTaskReadersSupported(
                original.toBuilder().addSplits(split).build()));
    }

    @Test void historyQualificationRequiresTheCurrentExactWorkerAndOneOriginalScope(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        var process = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(directory);
        try {
            var fences = new org.pangrova.worker.task.admission.WorkerAdmissionFences(process, () -> true);
            var current = fences.currentOwner();
            fences.requireHandshake();
            fences.observeEpoch(5);
            var execution = org.pangrova.protocol.v2.ExecutionOwnerIdentity.newBuilder()
                    .setOwnerId("original-coordinator").setOwnerIncarnation("run-1").setFencingToken(3).build();
            fences.verifyExecution("query", execution);
            var split = acceptedPaimonMetadata("tenant-a", "s3://bucket/warehouse/orders");
            var inventory = org.pangrova.testing.testkit.function.ActualNativeCatalogue.inventory();
            var scope = org.pangrova.protocol.catalog.PaimonAcceptedSnapshotReadContract
                    .placementSource(split, "tenant-a");
            var qualification = new org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification(
                    java.util.Set.of(org.pangrova.protocol.catalog.PaimonSnapshotHistoryQualification
                            .cohort(scope, "history-worker", current.workerExecutionIdentity().admissionDomainId())),
                    Sha256Digests.sha256Hex(inventory.toByteArray()));
            var task = acceptedPaimonRequest(split).toBuilder()
                    .setDeadlineEpochMs(System.currentTimeMillis() + 60_000L)
                    .setAttempt(org.pangrova.protocol.v2.TaskAttemptId.newBuilder().setQueryOrJobId("query")
                            .setControlEpoch(5).setExecutionOwner(execution)
                            .setWorkerExecutionIdentity(current.workerExecutionIdentity().toProto())).build();
            NativePaimonSnapshotHistoryQualification.requireAdmitted(
                    task, "history-worker", current, qualification, inventory);
            var previousWorker = current.workerExecutionIdentity().toProto().toBuilder()
                    .setIncarnationId(java.util.UUID.randomUUID().toString());
            var previousTask = task.toBuilder().setAttempt(task.getAttempt().toBuilder()
                    .setWorkerExecutionIdentity(previousWorker)).build();
            assertThrows(IllegalStateException.class, () -> NativePaimonSnapshotHistoryQualification.requireAdmitted(
                    previousTask, "history-worker", current, qualification, inventory));
            assertThrows(IllegalStateException.class, () -> NativePaimonSnapshotHistoryQualification.requireAdmitted(
                    task.toBuilder().addSplits(DataSplit.getDefaultInstance()).build(), "history-worker", current, qualification,
                    inventory));
            assertThrows(IllegalStateException.class, () -> NativePaimonSnapshotHistoryQualification.requireAdmitted(
                    task, "history-worker", current, qualification, inventory.toBuilder().setNativeEngineVersion("other").build()));
            fences.observeEpoch(6);
            assertThrows(org.pangrova.worker.exception.ControlEpochFenceException.class,
                    () -> NativePaimonSnapshotHistoryQualification.requireAdmitted(
                            task, "history-worker", current, qualification, inventory));
        } finally {
            process.closeAfterDrain(() -> {});
        }
    }

    private static TaskRequest acceptedPaimonRequest(DataSplit split) {
        return TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_READ)
                .setSecurity(SecurityContext.newBuilder().setPrincipal("reader").setTenantId("tenant-a"))
                .addSplits(split).build();
    }

    private static DataSplit acceptedPaimonMetadata(String tenant, String tableRoot) {
        return acceptedPaimonMetadata(tenant, tableRoot, "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private static DataSplit acceptedPaimonMetadata(String tenant, String tableRoot, byte[] bytes) {
        String revision = "ba45af14-6406-41c9-9ace-875660c66e4a";
        String fingerprint = "a".repeat(64);
        var catalog = CATALOG.toBuilder().setConnectorProvider("paimon")
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFrom(new byte[32]))).build();
        var metadata = PaimonAcceptedSnapshotMetadata.newBuilder().setTableRoot(tableRoot).setTenantId(tenant)
                .setPublicationRevision(revision).setPublicationFingerprint(fingerprint)
                .setSnapshotJson(ByteString.copyFrom(bytes));
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_METADATA_JSON)
                .setSystemTable(SystemTableSplitDetail.newBuilder().setSnapshotId(7)
                        .setKind(SystemTableSplitDetail.Kind.PAIMON_ACCEPTED_SNAPSHOT)
                        .setObjectSha256(ByteString.copyFrom(Sha256Digests.sha256().digest(bytes)))
                        .setPaimonAcceptedSnapshot(metadata)).build();
        String locator = "paimon-receipt:" + Sha256Digests.sha256Hex(bytes);
        return DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput("paimon",
                "lake.db.orders$snapshots", "paimon-publication-v1:" + revision + ":" + fingerprint,
                locator, locator, 0, bytes.length, Map.of(), detail)).toBuilder().setCatalog(catalog).build();
    }

    private static HashMap<String, String> s3Properties() {
        return new HashMap<>(Map.of("warehouse", "s3://bucket/warehouse",
                "native.storage.s3.endpoint", "http://minio.example.invalid:9000",
                "native.storage.s3.region", "test-region", "native.storage.s3.path-style-access", "true",
                "native.storage.s3.tls-enabled", "false", "native.storage.s3.access-key", "catalog-access",
                "native.storage.s3.secret-key", "catalog-secret"));
    }
}
