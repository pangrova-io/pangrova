package org.pangrova.protocol.source;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.DeletionVectorReference;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.LsmLevelDetail;
import org.pangrova.protocol.v2.PaimonChangelogProducer;
import org.pangrova.protocol.v2.PaimonMergeEngine;
import org.pangrova.protocol.v2.PaimonMergePolicy;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.PaimonSplitDetail;
import org.pangrova.protocol.v2.PhysicalFileReference;
import org.pangrova.protocol.v2.PhysicalFileScanDetail;
import org.pangrova.protocol.v2.SchemaEvolution;
import org.pangrova.protocol.v2.TaskKind;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonMowExactSourceFileContractTest {
    static final String ROOT = "s3://bucket/warehouse/table";
    static final String DATA = ROOT + "/bucket-0/data.parquet";
    static final String VECTOR = ROOT + "/bucket-0/deletion-vector";
    private static final String FIXTURE_SCOPE = "a".repeat(64);

    @Test
    void originalVisibleMowFileWithIndependentVersionedVector() {
        var split = fixture(FIXTURE_SCOPE, true);
        assertThat(ExactSourceReadContract.isPaimonMow(split)).isTrue();
        assertThat(ExactSourceReadContract.memberLocations(split)).containsExactly(DATA, VECTOR);
        assertThat(ExactSourceReadContract.memberRevisions(split)).containsExactly(
                revision(FIXTURE_SCOPE, DATA, "data-v5", 200),
                revision(FIXTURE_SCOPE, VECTOR, "vector-v5", 64));
        assertThat(DataSplitProtoCodec.requireStableSplitId(split)).isEqualTo(split.getSplitId());
        ExactSourceReadContract.requireTaskReaderSupported(split, TaskKind.TASK_KIND_READ);
    }

    @Test
    void originalVisibleMowFileWithoutVectorKeepsItsLogicalReadIdentity() {
        var split = fixture(FIXTURE_SCOPE, false);
        assertThat(ExactSourceReadContract.isPaimonMow(split)).isTrue();
        assertThat(ExactSourceReadContract.memberLocations(split)).containsExactly(DATA);
        assertThat(ExactSourceReadContract.memberRevisions(split)).containsExactly(
                revision(FIXTURE_SCOPE, DATA, "data-v5", 200));
        assertThat(split.getSplitId()).isNotEqualTo(fixture(FIXTURE_SCOPE, true).getSplitId());
        ExactSourceReadContract.requireTaskReaderSupported(split, TaskKind.TASK_KIND_READ);
    }

    static DataSplit fixture(String scopeSha, boolean hasVector) {
        var primary = revision(scopeSha, DATA, "data-v5", 200);
        var index = revision(scopeSha, VECTOR, "vector-v5", 64);
        var scan = PhysicalFileScanDetail.newBuilder().setPhysicalRows(5).setRowEnd(5).setFileSchemaId(0)
                .setSchemaEvolution(SchemaEvolution.getDefaultInstance());
        if (hasVector) {
            scan.setDeletionVector(DeletionVectorReference.newBuilder().setOpaqueLocation(VECTOR)
                    .setByteOffset(8).setByteLength(20).setPhysicalRows(5).setCardinality(2)
                    .setExactRevision(ObjectRevisionCodec.encode(index)));
        }
        var physical = PhysicalFileReference.newBuilder().setOpaqueLocation(DATA).setFileSize(200)
                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setScan(scan).setMaxSequenceNumber(5)
                .setExactRevision(ObjectRevisionCodec.encode(primary));
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setPhysicalFileScan(scan).setPaimon(PaimonSplitDetail.newBuilder()
                        .setReadMode(PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY).setSnapshotId(5)
                        .setBucketId(0).setDeletionVectorsEnabled(true).addPrimaryKeys("id")
                        .setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                        .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                        .setMergePolicy(PaimonMergePolicy.getDefaultInstance())
                        .addLsmLevels(LsmLevelDetail.newBuilder().setLevel(1).setTotalRecordCount(5)
                                .addFiles(physical))).build();
        var raw = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput("paimon",
                "lake.db.records", "5", DATA, DATA, 0, 200, Map.of(), detail)).toBuilder()
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                        .setCatalogIncarnationId("instance").setCatalogRevision(1).setConnectorProvider("paimon")
                        .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]))).build();
        var privateSplit = ExactSourceReadContract.attach(raw, primary);
        var scope = new CatalogObjectMembership.Scope(scopeSha, ROOT);
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "instance", 1),
                "fixture", new UUID(0, 1), "main", "db", "records", scope, 0, "fixture-schema");
        var receipts = hasVector ? List.of(member(scopeSha, DATA, primary), member(scopeSha, VECTOR, index))
                : List.of(member(scopeSha, DATA, primary));
        var publication = new PaimonRetainedPublication(root, new UUID(0, 5), 5,
                "1".repeat(64), "2".repeat(64), "3".repeat(64), receipts.size());
        var candidate = new PaimonRetainedFileRead.Candidate(hasVector ? List.of(0L, 1L) : List.of(0L), privateSplit);
        return new PaimonRetainedFileRead(publication, candidate, receipts).submissionSplit();
    }

    private static ExactObjectRevision revision(String scope, String location, String version, long length) {
        return new ExactObjectRevision(StorageType.S3, scope, java.net.URI.create(location).getPath().substring(1),
                version, length);
    }

    private static CatalogObjectMembership.Receipt member(String scope, String location, ExactObjectRevision revision) {
        return new CatalogObjectMembership.Receipt(scope, location, revision.versionId(), revision.sizeBytes(),
                "4".repeat(64));
    }
}
