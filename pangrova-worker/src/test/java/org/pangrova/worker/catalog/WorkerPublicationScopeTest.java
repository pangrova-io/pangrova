package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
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

import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Scope reconstruction only: no claim of Native dispatch or provider I/O qualification. */
class WorkerPublicationScopeTest {
    private static final String ENDPOINT = "https://storage.example.test";
    private static final long SIZE = 200;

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
            assertScope(ExactSourceReadContract.attachPaimon(raw,
                    original.exactRevision("data.parquet", "version-1", SIZE), root), storage, original);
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
