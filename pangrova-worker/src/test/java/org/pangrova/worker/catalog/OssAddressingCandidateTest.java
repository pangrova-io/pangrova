package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.OssExecutionSettings;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OssAddressingCandidateTest {
    @Test
    void explicitCnameSurvivesWireAndOldModesRemainUnchangedWithoutOpeningDispatch() throws Exception {
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("fixture").build();
        var properties = new HashMap<>(Map.of(
                "warehouse", "oss://bucket/root",
                "native.storage.oss.endpoint", "https://custom.example",
                "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.path-style-access", "false",
                "native.storage.oss.tls-enabled", "true",
                "native.storage.oss.access-key", "fixture-access",
                "native.storage.oss.secret-key", "fixture-secret"));
        var legacy = NativeObjectStoreBindingFactory.createOssCandidate(catalog, "tenant", properties);
        assertThat(legacy.getOss().getAddressingMode())
                .isEqualTo(OssExecutionSettings.AddressingMode.ADDRESSING_MODE_UNSPECIFIED);
        assertThat(CatalogStorageRoutingContract.ossAddressing(legacy.getOss()))
                .isEqualTo(StorageAddressingMode.VIRTUAL_HOSTED);
        properties.put("native.storage.oss.addressing-mode", "cname");
        var candidate = NativeObjectStoreBindingFactory.createOssCandidate(catalog, "tenant", properties);
        var roundTrip = ObjectStoreExecutionBinding.parseFrom(candidate.toByteArray());
        assertThat(roundTrip.getOss().getAddressingMode())
                .isEqualTo(OssExecutionSettings.AddressingMode.ADDRESSING_MODE_CNAME);
        assertThat(CatalogStorageRoutingContract.ossAddressing(roundTrip.getOss()))
                .isEqualTo(StorageAddressingMode.CNAME);
        assertThatThrownBy(() -> NativeObjectStoreBindingFactory.create(catalog, "tenant", properties))
                .hasMessageContaining("not qualified");
        var drift = roundTrip.getOss().toBuilder().setPathStyleAccess(true).build();
        assertThatThrownBy(() -> CatalogStorageRoutingContract.ossAddressing(drift))
                .isInstanceOf(IllegalArgumentException.class);
        var unknown = roundTrip.getOss().toBuilder().setAddressingModeValue(99).build();
        assertThatThrownBy(() -> CatalogStorageRoutingContract.ossAddressing(unknown))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void workerReconstructsOriginalCnameReceiptAndRefusesLegacyModeDrift() {
        String root = "oss://fixture-bucket/warehouse";
        String endpoint = "https://custom.example";
        String file = root + "/data.parquet";
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("iceberg")
                .setCatalogIncarnationId("instance").setCatalogRevision(1)
                .setConfigurationFingerprint(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(new byte[32]))).build();
        var binding = ObjectStoreExecutionBinding.newBuilder().setCatalog(catalog).setTenantId("tenant")
                .setWarehouseUri(root).setOss(OssExecutionSettings.newBuilder().setEndpoint(endpoint)
                        .setRegion("cn-hangzhou").setTlsEnabled(true).setAccessKey("fixture")
                        .setSecretKey("fixture-secret")
                        .setAddressingMode(OssExecutionSettings.AddressingMode.ADDRESSING_MODE_CNAME)).build();
        var location = ObjectLocation.forRoot(ExactSourceReadContract.REVISION_PROFILE, StorageType.OSS,
                root, endpoint, "cn-hangzhou", Map.of(),
                Map.of("path-style-access", "false", StorageAddressingMode.OPTION, "cname"));
        var ordinary = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", "lake.db.records", "1", file, file, 0, 5, Map.of(),
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                        .setIceberg(IcebergSplitDetail.newBuilder().setReadMode(
                                IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT).setSnapshotId(1)
                                .setDataFileSizeBytes(5)).build())).toBuilder().setCatalog(catalog).build();
        var split = ExactSourceReadContract.attach(ordinary, location.exactRevision("data.parquet", "original", 5));
        assertThat(WorkerStorageRevisionScope.sourceFileLocation(split, binding).revisionScopeSha256())
                .isEqualTo(location.revisionScopeSha256());
        var drift = binding.toBuilder().setOss(binding.getOss().toBuilder().clearAddressingMode()).build();
        assertThatThrownBy(() -> WorkerStorageRevisionScope.sourceFileLocation(split, drift))
                .isInstanceOf(org.pangrova.common.exception.PangrovaException.class);
    }
}
