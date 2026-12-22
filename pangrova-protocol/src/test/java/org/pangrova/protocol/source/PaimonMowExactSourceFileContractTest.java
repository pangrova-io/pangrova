package org.pangrova.protocol.source;

import org.pangrova.protocol.catalog.PaimonOssLogicalReadContract;

import org.pangrova.protocol.catalog.CanonicalTaskRequests;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonOssLogicalReadQualification;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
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
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

    @Test
    void independentOssLogicalCohortBindsTheOriginalDataAndVectorBudget() {
        var split = fixture(FIXTURE_SCOPE, true, StorageType.OSS);
        var task = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_READ).addSplits(split)
                .setSecurity(SecurityContext.newBuilder().setTenantId("fixture"))
                .setResourceGrant(StageResourceGrant.newBuilder().setNativeMemoryBytes(1024)
                        .setObjectStoreReadBytes(264)).build();
        var source = PaimonOssLogicalReadContract.requireTask(task);
        CanonicalTaskRequests.requireTaskReadersSupported(task);
        assertThat(org.pangrova.protocol.catalog.CanonicalTaskRequests.requiresOriginalWorkerPlacement(task)).isTrue();
        assertThat(source.tableRoot()).isEqualTo("oss://bucket/warehouse/table");
        assertThat(ExactSourceReadContract.memberRevisions(split)).extracting(ExactObjectRevision::provider)
                .containsExactly(StorageType.OSS, StorageType.OSS);
        var worker = new WorkerExecutionIdentity(new UUID(0, 1).toString(), new UUID(0, 2).toString());
        var proof = new PaimonOssLogicalReadQualification(
                Set.of(PaimonOssLogicalReadQualification.cohort(source, worker)), "1".repeat(64), "2".repeat(64));
        assertThat(proof.supports(source, worker)).isTrue();
    }

    @Test
    void originalLookupTaskBindsTheIndependentDataAndIndexClaims() {
        var scope = "eb4e1a00137d3c514219dd0b43be46dd4de3d2cb9662811072e6765cdbfb5e97";
        var source = fixture(scope, true);
        var first = source.getFileDetail().getPaimon().getLsmLevels(0).getFiles(0);
        var split = lookup(source, List.of(first));
        assertThat(split.getSplitId()).isEqualTo(
                "exact-source-v1:0c0f5bfafe8e96cea375ec94ceba97eaf05ef2646e6b6e3c74ef85916a0bc2da");
        assertThat(ExactSourceReadContract.memberLocations(split)).containsExactly(DATA, VECTOR);
        var task = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_READ).addSplits(split)
                .setSecurity(SecurityContext.newBuilder().setTenantId("fixture").setPrincipal("reader")).build();
        CanonicalTaskRequests.requireTaskReadersSupported(task);
        assertThatThrownBy(() -> CanonicalTaskRequests.requireTaskReadersSupported(task.toBuilder()
                .setTaskKind(TaskKind.TASK_KIND_BACKGROUND_EXPORT).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CanonicalTaskRequests.requireTaskReadersSupported(task.toBuilder()
                .addSplits(split).build())).isInstanceOf(IllegalArgumentException.class);
        var nextUri = ROOT + "/bucket-0/next.parquet";
        var next = first.toBuilder().setOpaqueLocation(nextUri).setMinSequenceNumber(6).setMaxSequenceNumber(8)
                .setExactRevision(ObjectRevisionCodec.encode(revision(scope, nextUri, "next-v6", 200)));
        assertThatThrownBy(() -> lookup(source, List.of(first, next.build())))
                .isInstanceOf(IllegalArgumentException.class);
        next.getScanBuilder().getDeletionVectorBuilder().setByteOffset(32);
        var shared = lookup(source, List.of(first, next.build()));
        assertThat(ExactSourceReadContract.memberLocations(shared)).containsExactly(DATA, nextUri, VECTOR);
        assertThat(ExactSourceReadContract.memberRevisions(shared)).hasSize(3);
        next.getScanBuilder().getDeletionVectorBuilder().getExactRevisionBuilder().setVersionId("other");
        assertThatThrownBy(() -> lookup(source, List.of(first, next.build())))
                .isInstanceOf(IllegalArgumentException.class);
        next.getScanBuilder().getDeletionVectorBuilder().clearExactRevision();
        assertThatThrownBy(() -> lookup(source, List.of(first, next.build())))
                .isInstanceOf(IllegalArgumentException.class);
        var oss = fixture(scope, true, StorageType.OSS);
        assertThatThrownBy(() -> lookup(oss, oss.getFileDetail().getPaimon().getLsmLevels(0).getFilesList()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static DataSplit lookup(DataSplit source, List<PhysicalFileReference> files) {
        var detail = source.getFileDetail().toBuilder();
        var group = detail.getPaimonBuilder().setNeedsMerge(true)
                .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_LOOKUP);
        group.getLsmLevelsBuilder(0).clearFiles().addAllFiles(files).setTotalRecordCount(files.size() * 5L);
        var uri = source.getOpaqueLocation();
        var raw = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput("paimon",
                source.getSourceId(), "5", uri, uri, 0, 200, Map.of(), detail.build())).toBuilder()
                .setCatalog(source.getCatalog()).build();
        return ExactSourceReadContract.attachPaimon(raw, ObjectRevisionCodec.decode(source.getExactSourceRevision()),
                source.getPaimonExactTableRoot());
    }

    static DataSplit fixture(String scopeSha, boolean hasVector) {
        return fixture(scopeSha, hasVector, StorageType.S3);
    }

    private static DataSplit fixture(String scopeSha, boolean hasVector, StorageType provider) {
        var rootUri = provider == StorageType.OSS ? "oss://bucket/warehouse/table" : ROOT;
        var dataUri = rootUri + "/bucket-0/data.parquet";
        var vectorUri = rootUri + "/bucket-0/deletion-vector";
        var primary = revision(provider, scopeSha, dataUri, "data-v5", 200);
        var index = revision(provider, scopeSha, vectorUri, "vector-v5", 64);
        var scan = PhysicalFileScanDetail.newBuilder().setPhysicalRows(5).setRowEnd(5).setFileSchemaId(0)
                .setSchemaEvolution(SchemaEvolution.getDefaultInstance());
        if (hasVector) {
            scan.setDeletionVector(DeletionVectorReference.newBuilder().setOpaqueLocation(vectorUri)
                    .setByteOffset(8).setByteLength(20).setPhysicalRows(5).setCardinality(2)
                    .setExactRevision(ObjectRevisionCodec.encode(index)));
        }
        var physical = PhysicalFileReference.newBuilder().setOpaqueLocation(dataUri).setFileSize(200)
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
                "lake.db.records", "5", dataUri, dataUri, 0, 200, Map.of(), detail)).toBuilder()
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                        .setCatalogIncarnationId("instance").setCatalogRevision(1).setConnectorProvider("paimon")
                        .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]))).build();
        var privateSplit = ExactSourceReadContract.attach(raw, primary);
        var scope = new CatalogObjectMembership.Scope(scopeSha, rootUri);
        var root = new PaimonRetainedPublication.Root(new SourceCatalogDeployment("lake", "instance", 1),
                "fixture", new UUID(0, 1), "main", "db", "records", scope, 0, "fixture-schema");
        var receipts = hasVector ? List.of(member(scopeSha, dataUri, primary), member(scopeSha, vectorUri, index))
                : List.of(member(scopeSha, dataUri, primary));
        var publication = new PaimonRetainedPublication(root, new UUID(0, 5), 5,
                "1".repeat(64), "2".repeat(64), "3".repeat(64), receipts.size());
        var candidate = new PaimonRetainedFileRead.Candidate(hasVector ? List.of(0L, 1L) : List.of(0L), privateSplit);
        return new PaimonRetainedFileRead(publication, candidate, receipts).submissionSplit();
    }

    private static ExactObjectRevision revision(String scope, String location, String version, long length) {
        return revision(StorageType.S3, scope, location, version, length);
    }

    private static ExactObjectRevision revision(StorageType provider, String scope, String location, String version,
            long length) {
        return new ExactObjectRevision(provider, scope, java.net.URI.create(location).getPath().substring(1),
                version, length);
    }

    private static CatalogObjectMembership.Receipt member(String scope, String location, ExactObjectRevision revision) {
        return new CatalogObjectMembership.Receipt(scope, location, revision.versionId(), revision.sizeBytes(),
                "4".repeat(64));
    }
}
