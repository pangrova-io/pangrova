package org.pangrova.protocol.source;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.task.CanonicalTaskRequests;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.TaskKind;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExactSourceReadContractTest {
    private static final String URI = "s3://bucket/warehouse/file.parquet";
    private static final String KEY = "warehouse/file.parquet";
    private static final String SCOPE = "a".repeat(64);
    private static final long SIZE = 200;

    @Test
    void exactVersionIdentityIsDisjointFromLegacyAndCannotBeReplacedOrStripped() {
        var legacy = split(URI);
        String historical = DataSplitProtoCodec.requireStableSplitId(legacy);
        var original = revision(StorageType.S3, "version-a");
        var qualified = ExactSourceReadContract.attach(legacy, original);
        assertThat(qualified.getSplitId()).startsWith(ExactSourceReadContract.ID_PREFIX).isNotEqualTo(historical);
        assertThat(DataSplitProtoCodec.requireStableSplitId(qualified)).isEqualTo(qualified.getSplitId());
        assertThat(ExactSourceReadContract.require(qualified)).isEqualTo(original);
        assertThat(ExactSourceReadContract.attach(qualified, original)).isEqualTo(qualified);
        assertThat(ExactSourceReadContract.attach(legacy, revision(StorageType.S3, "version-b")).getSplitId())
                .isNotEqualTo(qualified.getSplitId());
        assertThatThrownBy(() -> ExactSourceReadContract.attach(qualified, revision(StorageType.S3, "version-b")))
                .isInstanceOf(IllegalArgumentException.class);
        var tampered = qualified.toBuilder().setExactSourceRevision(qualified.getExactSourceRevision().toBuilder()
                .setVersionId("version-b")).build();
        assertThatThrownBy(() -> ExactSourceReadContract.require(tampered)).isInstanceOf(IllegalArgumentException.class);
        var stripped = qualified.toBuilder().clearExactSourceRevision().build();
        assertThatThrownBy(() -> DataSplitProtoCodec.requireStableSplitId(stripped))
                .hasMessageContaining("lacks its exact");
        assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(stripped))
                .hasMessageContaining("lacks its exact");
        assertThat(DataSplitProtoCodec.requireStableSplitId(legacy)).isEqualTo(historical);
    }

    @Test
    void onlyWholeSnapshotParquetWithoutUnprovenDependentFilesCanPrepare() {
        var legacy = split(URI);
        var receipt = revision(StorageType.S3, "version-a");
        var detail = legacy.getFileDetail();
        var iceberg = detail.getIceberg();
        for (var unsupported : java.util.List.of(
                detail.toBuilder().setFileFormat(FileFormat.FILE_FORMAT_ORC).build(),
                detail.toBuilder().setIceberg(iceberg.toBuilder().setReadMode(
                        IcebergReadMode.ICEBERG_READ_MODE_INCREMENTAL)).build(),
                detail.toBuilder().setIceberg(iceberg.toBuilder().addDeleteFiles(
                        org.pangrova.protocol.v2.DeleteFileDetail.newBuilder().setOpaqueLocation("delete"))).build(),
                detail.toBuilder().setSchemaDescriptorRef(1).build(),
                detail.toBuilder().setIceberg(iceberg.toBuilder().setSnapshotId(99)).build())) {
            assertThatThrownBy(() -> ExactSourceReadContract.attach(
                    DataSplitProtoCodec.withFileDetail(legacy, unsupported), receipt))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> ExactSourceReadContract.attach(legacy, revision(StorageType.OSS, "version-a")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExactSourceReadContract.attach(legacy,
                        new ExactObjectRevision(StorageType.S3, SCOPE, KEY + "-other", "version-a", SIZE)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExactSourceReadContract.attach(legacy,
                        new ExactObjectRevision(StorageType.S3, SCOPE, KEY, "version-a", SIZE - 1)))
                .isInstanceOf(IllegalArgumentException.class);
        var oss = ExactSourceReadContract.attach(split("oss://bucket/" + KEY), revision(StorageType.OSS, "version-a"));
        assertThat(ExactSourceReadContract.require(oss).provider()).isEqualTo(StorageType.OSS);
    }

    @Test
    void canonicalTaskAdmissionCannotSilentlyReadTheLatestVersion() {
        var legacy = split(URI);
        var qualified = ExactSourceReadContract.attach(legacy, revision(StorageType.S3, "version-a"));
        var request = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_READ, new byte[]{1});
        assertThatCode(() -> CanonicalTaskRequests.validateForAdmission(request.clone().addSplits(legacy).build()))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> CanonicalTaskRequests.validateForAdmission(request.clone().addSplits(qualified).build()))
                .hasMessageContaining("qualified version-aware Native reader");
        assertThatThrownBy(() -> CanonicalTaskRequests.validateForAdmission(request.clone()
                .addSplits(qualified.toBuilder().clearExactSourceRevision()).build()))
                .hasMessageContaining("lacks its exact");
    }

    private static ExactObjectRevision revision(StorageType provider, String version) {
        return new ExactObjectRevision(provider, SCOPE, KEY, version, SIZE);
    }

    private static DataSplit split(String location) {
        var file = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", "lake.db.records", "1", location, location, 0, SIZE, Map.of(),
                FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                        .setIceberg(IcebergSplitDetail.newBuilder().setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                                .setSnapshotId(1).setDataFileSizeBytes(SIZE)).build()));
        return file.toBuilder().setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                .setCatalogIncarnationId("instance").setCatalogRevision(1).setConnectorProvider("iceberg")
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]))).build();
    }
}
