package org.pangrova.worker.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.IndexEvalHintDetail;
import org.pangrova.protocol.v2.LsmLevelDetail;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.OssExecutionSettings;
import org.pangrova.protocol.v2.PaimonChangelogProducer;
import org.pangrova.protocol.v2.PaimonMergeEngine;
import org.pangrova.protocol.v2.PaimonMergePolicy;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.PaimonSplitDetail;
import org.pangrova.protocol.v2.PhysicalFileReference;
import org.pangrova.protocol.v2.PhysicalFileScanDetail;
import org.pangrova.protocol.v2.S3ExecutionSettings;
import org.pangrova.protocol.v2.SchemaEvolution;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture;

import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Scope reconstruction only: no claim of Native dispatch or provider I/O qualification. */
class WorkerPublicationScopeTest {
    private static final String ENDPOINT = "https://storage.example.test";
    private static final long SIZE = 200;

    @Test
    void managedReadIsSealedOverTheNetworkRequestWithoutAnyWriteOrExternalAuthority() {
        var task = managedRead(ossData());
        var input = new ManagedOssParquetRead(task);
        var route = ossRoute();
        var storage = input.project(route, route);
        ManagedOssParquetRead.requireExclusiveRole(storage);
        assertThat(NativeStorageScopeResolver.isUnqualifiedRoute(storage)).isFalse();
        assertThat(NativeStorageScopeResolver.isUnqualifiedRoute(
                storage.toBuilder().clearQualifiedManagedOssParquetRead().build())).isTrue();
        var read = storage.getQualifiedManagedOssParquetRead();
        assertThat(read.getTaskSha256().toByteArray()).containsExactly(CanonicalTaskAdmissionSeals.digest(task));
        assertThat(read.getScopeSha256()).isEqualTo(task.getSplits(0).getExactSourceRevision().getScopeSha256());
        assertThat(read.getServerSideEncryptionValue()).isZero();
        assertThat(storage.hasOrdinaryOssWritePolicy()).isFalse();
        assertThatThrownBy(() -> WorkerNativeStorageTasks.prepare(task, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ManagedOssParquetRead(task.toBuilder().addWorkerLocalStorageBindings(storage).build()))
                .isInstanceOf(IllegalArgumentException.class);
        var mixed = storage.toBuilder();
        mixed.getQualifiedExternalPaimonReadBuilder().setTaskSha256(read.getTaskSha256());
        assertThatThrownBy(() -> ManagedOssParquetRead.requireExclusiveRole(mixed.build()))
                .isInstanceOf(SecurityException.class);
        var writer = storage.toBuilder();
        writer.getOrdinaryOssWritePolicyBuilder().setScopeSha256(read.getScopeSha256());
        assertThatThrownBy(() -> ManagedOssParquetRead.requireExclusiveRole(writer.build()))
                .isInstanceOf(SecurityException.class);
    }

    @Test
    void readLosesAuthorityWhenOriginalWorkerOrCoordinatorChanges(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        var process = org.pangrova.common.lifecycle.ProcessIncarnationStore.open(directory);
        try {
            var fences = new org.pangrova.worker.task.admission.WorkerAdmissionFences(process, () -> true);
            var owner = fences.currentOwner();
            var input = managedRead(ossData());
            fences.requireHandshake();
            fences.observeEpoch(input.getAttempt().getControlEpoch());
            fences.verifyExecution("query", input.getAttempt().getExecutionOwner());
            assertThatThrownBy(() -> ManagedOssParquetRead.requireCurrent(input, owner))
                    .isInstanceOf(IllegalStateException.class);
            var task = input.toBuilder().setAttempt(input.getAttempt().toBuilder()
                    .setWorkerExecutionIdentity(owner.workerExecutionIdentity().toProto())).build();
            ManagedOssParquetRead.requireCurrent(task, owner);
            fences.observeEpoch(input.getAttempt().getControlEpoch() + 1);
            assertThatThrownBy(() -> ManagedOssParquetRead.requireCurrent(task, owner))
                    .isInstanceOf(org.pangrova.worker.exception.ControlEpochFenceException.class);
        } finally {
            process.closeAfterDrain(() -> {});
        }
    }

    @Test
    void indexScopeUsesTheOriginalEncryptionKeyAndNeverTheDataRoot() {
        var route = ossRoute();
        route.put("native.storage.oss.sse-type", "KMS");
        route.put("native.storage.oss.sse-kms-key-id", "key-a");
        var split = indexedData(ossData(), route);
        var read = new ManagedOssParquetRead(managedRead(split));
        var storage = read.project(route, route);
        assertThat(storage.getQualifiedManagedOssParquetRead().getKmsKeyId()).isEqualTo("key-a");
        WorkerStorageRevisionScope.requireScalarHints(TaskKind.TASK_KIND_READ, split, storage);
        WorkerStorageRevisionScope.sourceFileLocation(split, storage);
        var changed = new java.util.HashMap<>(route);
        changed.put("native.storage.oss.sse-kms-key-id", "key-b");
        assertThatThrownBy(() -> read.project(route, changed)).isInstanceOf(SecurityException.class);
        var otherKey = read.project(changed, changed);
        assertThatThrownBy(() -> WorkerStorageRevisionScope.requireScalarHints(
                TaskKind.TASK_KIND_READ, split, otherKey)).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> WorkerStorageRevisionScope.requireScalarHints(
                TaskKind.TASK_KIND_WRITE, split, storage)).isInstanceOf(SecurityException.class);
    }

    @Test
    void noEncryptionDeclarationIsNotAnIndexGrant() {
        var route = ossRoute();
        route.put("native.storage.oss.sse-type", "AES256");
        var split = indexedData(ossData(), route);
        var read = new ManagedOssParquetRead(managedRead(split));
        WorkerStorageRevisionScope.requireScalarHints(TaskKind.TASK_KIND_READ, split, read.project(route, route));
        assertThatThrownBy(() -> read.project(ossRoute(), ossRoute())).isInstanceOf(IllegalArgumentException.class);
        var insecure = ossRoute();
        insecure.put("native.storage.oss.endpoint", "http://storage.example.test");
        insecure.put("native.storage.oss.tls-enabled", "false");
        assertThatThrownBy(() -> new ManagedOssParquetRead(managedRead(ossData())).project(insecure, insecure))
                .isInstanceOf(SecurityException.class);
    }

    private static Map<String, String> ossRoute() {
        return new java.util.HashMap<>(Map.of("warehouse", warehouse(StorageType.OSS),
                "native.storage.oss.endpoint", ENDPOINT, "native.storage.oss.region", region(StorageType.OSS),
                "native.storage.oss.tls-enabled", "true", "native.storage.oss.path-style-access", "true",
                "native.storage.oss.access-key", "fixture", "native.storage.oss.secret-key", "fixture-secret"));
    }

    private static TaskRequest managedRead(DataSplit data) {
        var task = CanonicalTaskRequestTestFixture.builder("managed", "query", 0, 0,
                TaskKind.TASK_KIND_READ, new byte[]{1}).addSplits(data);
        task.getResourceGrantBuilder().setObjectStoreReadBytes(2048);
        task.getSecurityBuilder().setTenantId("fixture");
        return task.build();
    }

    private static DataSplit ossData() {
        var root = warehouse(StorageType.OSS) + "/records";
        var raw = split(binding(StorageType.OSS, ConnectorFormat.ICEBERG), root + "/data.parquet",
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                        .setIceberg(IcebergSplitDetail.newBuilder().setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                                .setSnapshotId(1).setDataFileSizeBytes(SIZE)).build());
        var original = location(StorageType.OSS, ExactSourceReadContract.ICEBERG_REVISION_PROFILE, root);
        return ExactSourceReadContract.attachIceberg(raw, original.exactRevision("data.parquet", "v1", SIZE), root);
    }

    private static DataSplit indexedData(DataSplit source, Map<String, String> route) {
        String root = warehouse(StorageType.OSS) + "/indexes";
        String index = "1eb51c6f-76ef-42a6-9288-68c59af0ef6d";
        String key = "v3/lake/db/records/" + index + "/g0/e6d8e704-c064-42dc-acf8-1bc68ea85211/"
                + Sha256Digests.sha256Hex(source.getOpaqueLocation()).substring(0, 32) + ".idx";
        var location = ObjectLocation.forRoot("scalar-index", StorageType.OSS, root, ENDPOINT, region(StorageType.OSS),
                Map.of(), CatalogStorageRoutingContract.originalOssEncryptionOptions(route));
        var hint = IndexEvalHintDetail.newBuilder().setIndexId(index).setIndexType("BTREE").setGeneration(2)
                .setIndexFilePath(root + "/" + key).setIndexRootUri(root).setIndexSizeBytes(123)
                .setOriginalRevision(ObjectRevisionCodec.encode(location.exactRevision(key, "idx-v1", 123)))
                .setIndexSha256(ByteString.copyFrom(new byte[32])).setDataFilePath(source.getOpaqueLocation());
        hint.getPredicateBuilder().setColumn("id").getEqualToBuilder().getValueBuilder().setInt64Value(7);
        return source.toBuilder().setFileDetail(source.getFileDetail().toBuilder().addIndexEvalHints(hint)).build();
    }

    @Test
    void ordinaryAndPublishedIcebergPreserveTheirDistinctStorageProfiles() {
        for (var provider : new StorageType[]{StorageType.S3, StorageType.OSS}) {
            String warehouse = warehouse(provider);
            String root = warehouse + "/records";
            String file = root + "/data.parquet";
            var storage = binding(provider, ConnectorFormat.ICEBERG);
            var raw = split(storage, file, FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                    .setIceberg(IcebergSplitDetail.newBuilder().setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                            .setSnapshotId(1).setDataFileSizeBytes(SIZE)).build());
            var ordinary = location(provider, ExactSourceReadContract.REVISION_PROFILE, warehouse);
            var published = location(provider, ExactSourceReadContract.ICEBERG_REVISION_PROFILE, root);
            assertScope(ExactSourceReadContract.attach(raw,
                    ordinary.exactRevision("records/data.parquet", "version-1", SIZE)), storage, ordinary);
            assertScope(ExactSourceReadContract.attachIceberg(raw,
                    published.exactRevision("data.parquet", "version-1", SIZE), root), storage, published);
        }
    }

    @Test
    void retainedPaimonFilePreservesItsOriginalPublicationStorageProfile() {
        for (var provider : new StorageType[]{StorageType.S3, StorageType.OSS}) {
            String root = warehouse(provider) + "/records";
            String file = root + "/data.parquet";
            var storage = binding(provider, ConnectorFormat.PAIMON);
            var scan = PhysicalFileScanDetail.newBuilder().setPhysicalRows(1).setRowEnd(1)
                    .setSchemaEvolution(SchemaEvolution.getDefaultInstance()).build();
            var rawFile = PhysicalFileReference.newBuilder().setOpaqueLocation(file).setFileSize(SIZE)
                    .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setScan(scan);
            var paimon = PaimonSplitDetail.newBuilder().setReadMode(PaimonReadMode.PAIMON_READ_MODE_APPEND)
                    .setSnapshotId(1).setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                    .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                    .setMergePolicy(PaimonMergePolicy.getDefaultInstance())
                    .addLsmLevels(LsmLevelDetail.newBuilder().setTotalRecordCount(1).addFiles(rawFile));
            var raw = split(storage, file, FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                    .setPaimon(paimon).setPhysicalFileScan(scan).build());
            var original = location(provider, ExactSourceReadContract.PAIMON_REVISION_PROFILE, root);
            var exact = ExactSourceReadContract.attachPaimon(raw,
                    original.exactRevision("data.parquet", "version-1", SIZE), root);
            assertScope(exact, storage, original);
            if (provider == StorageType.OSS) {
                var route = ossRoute();
                route.put("native.storage.oss.sse-type", "AES256");
                var indexed = indexedData(exact, route);
                var local = new ManagedOssParquetRead(managedRead(indexed)).project(route, route);
                WorkerStorageRevisionScope.requireScalarHints(TaskKind.TASK_KIND_READ, indexed, local);
                assertScope(indexed, local, original);
            }
        }
    }

    private static void assertScope(DataSplit split, ObjectStoreExecutionBinding storage, ObjectLocation expected) {
        var actual = WorkerStorageRevisionScope.sourceFileLocation(split, storage);
        assertThat(actual.revisionScopeSha256()).isEqualTo(expected.revisionScopeSha256());
        assertThat(actual.profile().name()).isEqualTo(expected.profile().name());
        assertThat(actual.profile().type()).isEqualTo(expected.profile().type());
        assertThat(actual.baseKey()).isEqualTo(expected.baseKey());
    }

    private static DataSplit split(ObjectStoreExecutionBinding storage, String file, FileSplitDetail detail) {
        return DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                storage.getCatalog().getConnectorProvider(), "lake.db.records", "1", file, file, 0, SIZE,
                Map.of(), detail)).toBuilder().setCatalog(storage.getCatalog()).build();
    }

    private static String warehouse(StorageType provider) {
        return provider.name().toLowerCase(Locale.ROOT) + "://bucket/warehouse";
    }

    private static ObjectLocation location(StorageType provider, String profile, String root) {
        return ObjectLocation.forRoot(profile, provider, root, ENDPOINT, region(provider), Map.of(),
                Map.of("path-style-access", "true"));
    }

    private static String region(StorageType provider) {
        return provider == StorageType.S3 ? "us-east-1" : "cn-hangzhou";
    }

    private static ObjectStoreExecutionBinding binding(StorageType provider, ConnectorFormat format) {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setCatalogIncarnationId("instance")
                .setCatalogRevision(1).setConnectorProvider(format.connectorId())
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]));
        var result = ObjectStoreExecutionBinding.newBuilder().setCatalog(catalog).setTenantId("fixture")
                .setWarehouseUri(warehouse(provider));
        if (provider == StorageType.S3) {
            result.setS3(S3ExecutionSettings.newBuilder().setEndpoint(ENDPOINT).setRegion(region(provider))
                    .setAccessKey("fixture").setSecretKey("fixture-secret").setPathStyleAccess(true).setTlsEnabled(true));
        } else {
            result.setOss(OssExecutionSettings.newBuilder().setEndpoint(ENDPOINT).setRegion(region(provider))
                    .setAccessKey("fixture").setSecretKey("fixture-secret").setPathStyleAccess(true).setTlsEnabled(true));
        }
        return result.build();
    }
}
