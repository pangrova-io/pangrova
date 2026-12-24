package org.pangrova.protocol.source;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.protocol.CanonicalTaskRequestTestFixture;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.indexing.api.evaluation.SplitIndexEvalResult;
import org.pangrova.protocol.index.IndexEvalHintProtoCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.catalog.IcebergMixedReadQualification;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.DeleteFileDetail;
import org.pangrova.protocol.v2.DeleteFileType;
import org.pangrova.protocol.v2.IcebergEqualityDependency;
import org.pangrova.protocol.v2.IcebergEqualityPhysicalField;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.SystemTableSplitDetail;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.IndexEvalHintDetail;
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
import org.pangrova.protocol.v2.ScanPartitionDetail;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import org.pangrova.protocol.source.enums.ExactSourceLocatorKind;

class ExactSourceReadContractTest {
    private static final String URI = "s3://bucket/warehouse/file.parquet";
    private static final String KEY = "warehouse/file.parquet";
    private static final String SCOPE = "a".repeat(64);
    private static final long SIZE = 200;

    @Test
    void acceptedMetadataBindsOneCompleteCatalogJsonAndItsDeclaredTableKind() {
        var root = "s3://bucket/warehouse";
        var location = root + "/metadata/00002.metadata.json";
        var version = new ExactObjectRevision(StorageType.S3, SCOPE,
                "warehouse/metadata/00002.metadata.json", "original", SIZE);
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_METADATA_JSON)
                .setSystemTable(SystemTableSplitDetail.newBuilder()
                        .setKind(SystemTableSplitDetail.Kind.ICEBERG_HISTORY)).build();
        var raw = DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "iceberg", "lake.db.records$history", location, location, location, 0, SIZE, Map.of(), detail))
                .toBuilder().setCatalog(split(URI).getCatalog()).build();
        var exact = ExactSourceReadContract.attachIceberg(raw, version, root);
        assertThat(ExactSourceReadContract.require(exact)).isEqualTo(version);
        assertThatThrownBy(() -> ExactSourceReadContract.attach(raw, version))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(exact))
                .isInstanceOf(IllegalArgumentException.class);
        for (var changed : List.of(exact.toBuilder().setLength(SIZE - 1).build(),
                exact.toBuilder().setSourceId("lake.db.records$refs").build(),
                exact.toBuilder().setFileDetail(detail.toBuilder().setSystemTable(
                        detail.getSystemTable().toBuilder().setSnapshotId(21))).build(),
                exact.toBuilder().setFileDetail(detail.toBuilder().setSystemTable(
                        detail.getSystemTable().toBuilder().setKind(SystemTableSplitDetail.Kind.ICEBERG_REFS))).build())) {
            assertThatThrownBy(() -> ExactSourceReadContract.require(changed))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void typedPublicationScopeSelectsOnlyItsCanonicalProfile() {
        var ordinary = ExactSourceReadContract.attach(split(URI), revision(StorageType.S3, "version-a"));
        assertThat(ExactSourceReadContract.publicationScope(ordinary)).isEmpty();
        var iceberg = ExactSourceReadContract.attachIceberg(split(URI), revision(StorageType.S3, "version-a"),
                "s3://bucket/warehouse");
        var paimon = ExactSourceReadContract.attachPaimon(paimonSplit(), revision(StorageType.S3, "version-a"),
                "s3://bucket/warehouse");
        // This helper only decodes the typed namespace; it does not qualify a Lance reader.
        var lance = lanceSplit().toBuilder().setLanceExactTableRoot("s3://bucket/warehouse/dataset").build();
        assertScope(iceberg, ConnectorFormat.ICEBERG, ExactSourceReadContract.ICEBERG_REVISION_PROFILE);
        assertScope(paimon, ConnectorFormat.PAIMON, ExactSourceReadContract.PAIMON_REVISION_PROFILE);
        assertScope(lance, ConnectorFormat.LANCE, ExactSourceReadContract.LANCE_REVISION_PROFILE);
    }

    @Test
    void neutralLocatorKindsAndAcceptedPublicationKeepCanonicalIdentity() {
        assertThat(ExactSourceReadContract.locatorKind("ICEBERG"))
                .isEqualTo(ExactSourceLocatorKind.OBJECT_REVISION);
        assertThat(ExactSourceReadContract.locatorKind("PAIMON"))
                .isEqualTo(ExactSourceLocatorKind.OBJECT_REVISION);
        assertThat(ExactSourceReadContract.locatorKind("LANCE"))
                .isEqualTo(ExactSourceLocatorKind.MANIFEST_PARTITION);
        var split = lanceSplit();
        var catalog = split.getCatalog();
        String member = "b".repeat(64);
        var accepted = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(
                new org.pangrova.connector.api.metadata.SourceCatalogDeployment("lake", "instance", 1),
                "tenant", "table-5", 1, split.getOpaqueLocation(), 5,
                "_pangrova/prepared/" + member + ".manifest",
                new byte[32], new byte[32], 1024, "V2", member, 1, SCOPE);
        var direct = SourceSnapshotCodec.publication(accepted);
        var wire = SourceSnapshotCodec.publication(SourceSnapshotCodec.encode(accepted, catalog), catalog);
        assertThat(wire).isEqualTo(direct);
        assertThat(wire.tenant()).isEqualTo("tenant");
        assertThat(wire.tableId()).isEqualTo("table-5");
        assertThat(wire.datasetUri()).isEqualTo(split.getOpaqueLocation());
        assertThat(wire.exactRevisionScopeSha256()).isEqualTo(SCOPE);
        assertThat(wire.identity()).isEqualTo(new SourceSnapshotCodec.PublicationIdentity(
                5, member, "0".repeat(64), "0".repeat(64)));
    }

    private static void assertScope(DataSplit split, ConnectorFormat format, String profile) {
        var scope = ExactSourceReadContract.publicationScope(split).orElseThrow();
        assertThat(scope.format()).isEqualTo(format);
        assertThat(scope.scopeProfile()).isEqualTo(profile);
        assertThat(ExactSourceReadContract.publicationRoot(split)).contains(scope.tableRoot());
    }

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
    void publishedIcebergSplitBindsItsTableRootAndPhysicalDeclaration() {
        String root = "s3://bucket/warehouse/table";
        String file = root + "/data/a.parquet";
        var original = new ExactObjectRevision(StorageType.S3, SCOPE, "warehouse/table/data/a.parquet",
                "version-a", SIZE);
        var raw = split(file);
        var exact = ExactSourceReadContract.attachIceberg(raw, original, root);
        assertThat(ExactSourceReadContract.attachIceberg(exact, original, root)).isEqualTo(exact);
        assertThat(ExactSourceReadContract.require(exact)).isEqualTo(original);
        var read = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_READ, new byte[]{1});
        assertThatCode(() -> CanonicalTaskRequests.validateForAdmission(read.addSplits(exact).build()))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> ExactSourceReadContract.requireTaskReaderSupported(exact, TaskKind.TASK_KIND_WRITE))
                .hasMessageContaining("version-aware");
        assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(exact))
                .hasMessageContaining("version-aware");
        assertThatThrownBy(() -> ExactSourceReadContract.attach(exact, original)).hasMessageContaining("replaced");
        for (String other : java.util.List.of(root + "/", root + "-sibling", file, "s3://other/warehouse/table")) {
            assertThatThrownBy(() -> ExactSourceReadContract.attachIceberg(raw, original, other))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var changedPhysical = exact.getFileDetail().toBuilder()
                .setIceberg(exact.getFileDetail().getIceberg().toBuilder().setSpecId(9)).build();
        for (var altered : java.util.List.of(exact.toBuilder().clearIcebergExactTableRoot().build(),
                exact.toBuilder().setIcebergExactTableRoot("s3://bucket/warehouse").build(),
                exact.toBuilder().setFileDetail(changedPhysical).build())) {
            assertThatThrownBy(() -> DataSplitProtoCodec.requireStableSplitId(altered))
                    .hasMessageContaining("identity differs");
        }
        var rootOnly = raw.toBuilder().setIcebergExactTableRoot(root).build();
        assertThatThrownBy(() -> DataSplitProtoCodec.requireStableSplitId(rootOnly)).hasMessageContaining("lacks");
        assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(rootOnly))
                .hasMessageContaining("lacks");
    }

    @Test
    void managedScalarHintsBindTheOriginalIndexAndPreserveBothDataIdentities() {
        String root = "s3://bucket/warehouse";
        var receipt = revision(StorageType.S3, "version-a");
        var hint = acceptedIndex();
        for (var exact : List.of(ExactSourceReadContract.attachIceberg(split(URI), receipt, root),
                ExactSourceReadContract.attachPaimon(paimonSplit(), receipt, root))) {
            assertThat(ExactSourceReadContract.indexPruningFilePaths(exact)).containsExactly(URI);
            var selected = withIndex(exact, hint);
            var hints = IndexEvalHintProtoCodec.extractHints(selected);
            assertThat(hints).singleElement().satisfies(value ->
                    assertThat(value.originalRevision()).contains(ObjectRevisionCodec.decode(hint.getOriginalRevision())));
            var result = new SplitIndexEvalResult(Map.of(), Map.of(URI, hints));
            assertThat(IndexEvalHintProtoCodec.withHints(exact, result)).isEqualTo(selected);
            var rebound = exact.toBuilder().setCatalog(exact.getCatalog().toBuilder()
                    .setCatalogIncarnationId("recreated")).build();
            assertThatThrownBy(() -> IndexEvalHintProtoCodec.withHints(rebound, result))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("catalog");
            assertThatThrownBy(() -> IndexEvalHintProtoCodec.withHints(selected, result))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("previously bound");
            assertThat(DataSplitProtoCodec.requireStableSplitId(selected)).isEqualTo(exact.getSplitId());
            assertThat(ExactSourceReadContract.require(selected)).isEqualTo(receipt);
            ExactSourceReadContract.requireTaskReaderSupported(selected, TaskKind.TASK_KIND_READ);
            assertThatThrownBy(() -> ExactSourceReadContract.requireTaskReaderSupported(selected,
                    TaskKind.TASK_KIND_WRITE)).isInstanceOf(IllegalArgumentException.class);
            var artifact = hint.getOriginalRevision();
            for (var changed : List.of(hint.toBuilder().clearOriginalRevision(),
                    hint.toBuilder().clearIndexRootUri(), hint.toBuilder().clearPredicate(),
                    hint.toBuilder().setDataFilePath(URI + ".other"),
                    hint.toBuilder().setIndexRootUri(root + "/other"),
                    hint.toBuilder().setIndexId("b4007adc-7633-4be7-9038-68936900bccf"),
                    hint.toBuilder().setIndexSizeBytes(32), hint.toBuilder().clearIndexSha256(),
                    hint.toBuilder().setOriginalRevision(artifact.toBuilder().setVersionId("null")),
                    hint.toBuilder().setOriginalRevision(artifact.toBuilder().setScopeSha256(
                            exact.getExactSourceRevision().getScopeSha256())))) {
                assertThatThrownBy(() -> ExactSourceReadContract.require(withIndex(exact, changed.build())))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            for (var rewritten : List.of("/g3/", "/g00/", "/../")) {
                var bad = hint.toBuilder().setIndexFilePath(hint.getIndexFilePath().replace("/g0/", rewritten))
                        .setOriginalRevision(artifact.toBuilder()
                                .setObjectKey(artifact.getObjectKey().replace("/g0/", rewritten))).build();
                assertThatThrownBy(() -> ExactSourceReadContract.require(withIndex(exact, bad)))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
        var oss = ExactSourceReadContract.attachIceberg(split(URI.replace("s3:", "oss:")),
                revision(StorageType.OSS, "original"), root.replace("s3:", "oss:"));
        assertThat(ExactSourceReadContract.indexPruningFilePaths(oss)).containsExactly(oss.getOpaqueLocation());
        assertThatThrownBy(() -> ExactSourceReadContract.require(withIndex(oss, hint)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DataSplitProtoCodec.requireStableSplitId(withIndex(split(URI), hint)))
                .hasMessageContaining("lacks its exact");
        var unbound = ExactSourceReadContract.attach(split(URI), receipt);
        assertThat(ExactSourceReadContract.indexPruningFilePaths(unbound)).isEmpty();
        assertThatThrownBy(() -> ExactSourceReadContract.require(withIndex(unbound, hint)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static DataSplit withIndex(DataSplit data, IndexEvalHintDetail hint) {
        return data.toBuilder().setFileDetail(data.getFileDetail().toBuilder().addIndexEvalHints(hint)).build();
    }

    @Test
    void managedOssHintsRequireOneOriginalPublicationAndAnAdmittedRead() {
        var data = URI.replace("s3:", "oss:");
        var receipt = revision(StorageType.OSS, "original");
        var exact = ExactSourceReadContract.attachIceberg(split(data), receipt, "oss://bucket/warehouse");
        var hint = acceptedIndex(StorageType.OSS, data, "oss://bucket/");
        var selected = withIndex(exact, hint);
        assertThat(ExactSourceReadContract.require(selected)).isEqualTo(receipt);
        assertThat(DataSplitProtoCodec.requireStableSplitId(selected)).isEqualTo(exact.getSplitId());
        var request = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_READ, new byte[]{1})
                .addSplits(selected);
        request.getResourceGrantBuilder().setObjectStoreReadBytes(2 * SIZE).setNativeMemoryBytes(4096);
        request.getSecurityBuilder().setTenantId("tenant").setPrincipal("reader");
        CanonicalTaskRequests.requireTaskReadersSupported(request.build());
        assertThat(CanonicalTaskRequests.requiresOriginalWorkerPlacement(request.build())).isTrue();
        assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(selected))
                .isInstanceOf(IllegalArgumentException.class);
        var other = ExactSourceReadContract.attachIceberg(split(URI), revision(StorageType.S3, "original"),
                "s3://bucket/warehouse");
        for (var invalid : List.of(request.clone().addSplits(other), request.clone().addSplits(exact),
                request.clone().setTaskKind(TaskKind.TASK_KIND_BACKGROUND_EXPORT),
                request.clone().setTaskKind(TaskKind.TASK_KIND_WRITE), request.clone().clearResourceGrant(),
                request.clone().clearSecurity(), request.clone().setSourceManifestSha256(ByteString.copyFromUtf8("x")))) {
            assertThatThrownBy(() -> CanonicalTaskRequests.requireTaskReadersSupported(invalid.build()))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var s3Revision = acceptedIndex().getOriginalRevision();
        var crossed = hint.toBuilder().setOriginalRevision(s3Revision.toBuilder()
                .setObjectKey(hint.getOriginalRevision().getObjectKey())).build();
        assertThatThrownBy(() -> ExactSourceReadContract.require(withIndex(exact, crossed)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void managedSpatialHintsBindExactS3AndOssSourceAndRejectUnqualifiedBounds() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
            String root = scheme + "://bucket/warehouse";
            String file = root + "/file.parquet";
            var receipt = revision(provider, "old-data-version");
            var exact = ExactSourceReadContract.attachIceberg(split(file), receipt, root);
            var hint = acceptedIndex(provider, file, scheme + "://bucket/").toBuilder().setIndexType("R_TREE");
            hint.setPredicate(org.pangrova.protocol.v2.IndexPredicate.newBuilder().setColumn("x")
                    .setSpatialQuery(org.pangrova.protocol.v2.SpatialQueryPredicate.newBuilder()
                            .setOp("INTERSECTS").setMinX(-1).setMinY(0).setMaxX(0).setMaxY(1)));
            var selected = withIndex(exact, hint.build());
            assertThat(ExactSourceReadContract.require(selected)).isEqualTo(receipt);
            assertThat(DataSplitProtoCodec.requireStableSplitId(selected)).isEqualTo(exact.getSplitId());
            var hints = IndexEvalHintProtoCodec.extractHints(selected);
            assertThat(hints).singleElement().satisfies(value -> {
                assertThat(value.indexType().name()).isEqualTo("R_TREE");
                assertThat(value.originalRevision()).contains(ObjectRevisionCodec.decode(hint.getOriginalRevision()));
            });
            assertThat(IndexEvalHintProtoCodec.withHints(exact, new SplitIndexEvalResult(Map.of(), Map.of(file, hints))))
                    .isEqualTo(selected);
            var request = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_READ, new byte[]{1})
                    .addSplits(selected).build();
            var changedVersion = selected.toBuilder().setFileDetail(selected.getFileDetail().toBuilder()
                    .setIndexEvalHints(0, hint.clone().setOriginalRevision(hint.getOriginalRevision().toBuilder()
                            .setVersionId("replacement-index-version")))).build();
            assertThat(org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.digest(request.toBuilder()
                    .setSplits(0, changedVersion).build()))
                    .isNotEqualTo(org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.digest(request));
            assertThatThrownBy(() -> ExactSourceReadContract.require(selected.toBuilder()
                    .setExactSourceRevision(selected.getExactSourceRevision().toBuilder().setVersionId("latest-data")).build()))
                    .isInstanceOf(IllegalArgumentException.class);
            for (var badBox : List.of(hint.getPredicate().getSpatialQuery().toBuilder().setOp("WITHIN"),
                    hint.getPredicate().getSpatialQuery().toBuilder().setMinX(Double.NaN),
                    hint.getPredicate().getSpatialQuery().toBuilder().setMaxY(Double.POSITIVE_INFINITY),
                    hint.getPredicate().getSpatialQuery().toBuilder().setMinX(3))) {
                var invalid = hint.clone().setPredicate(hint.getPredicate().toBuilder().setSpatialQuery(badBox)).build();
                assertThatThrownBy(() -> ExactSourceReadContract.require(withIndex(exact, invalid)))
                        .isInstanceOf(IllegalArgumentException.class);
            }
            assertThatThrownBy(() -> ExactSourceReadContract.require(withIndex(exact,
                    hint.clone().setPredicate(acceptedIndex().getPredicate()).build())))
                    .isInstanceOf(IllegalArgumentException.class);
            var stale = hint.clone().setIndexFilePath(hint.getIndexFilePath().replace("/g0/", "/g3/"))
                    .setOriginalRevision(hint.getOriginalRevision().toBuilder().setObjectKey(
                            hint.getOriginalRevision().getObjectKey().replace("/g0/", "/g3/"))).build();
            assertThatThrownBy(() -> ExactSourceReadContract.require(withIndex(exact, stale)))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    private static IndexEvalHintDetail acceptedIndex() {
        return acceptedIndex(StorageType.S3, URI, "s3://bucket/");
    }

    private static IndexEvalHintDetail acceptedIndex(StorageType provider, String data, String root) {
        var index = "1eb51c6f-76ef-42a6-9288-68c59af0ef6d";
        var key = "warehouse/indexes/v3/lake/db/records/" + index + "/g0/e6d8e704-c064-42dc-acf8-1bc68ea85211/"
                + org.pangrova.common.crypto.Sha256Digests.sha256Hex(data).substring(0, 32) + ".idx";
        var artifact = new ExactObjectRevision(provider, "b".repeat(64), key, "idx-v1", 123);
        var hint = IndexEvalHintDetail.newBuilder().setIndexId(index).setIndexType("BTREE").setGeneration(2)
                .setIndexFilePath(root + key).setIndexRootUri(root + "warehouse/indexes")
                .setOriginalRevision(ObjectRevisionCodec.encode(artifact)).setIndexSizeBytes(artifact.sizeBytes())
                .setIndexSha256(ByteString.copyFrom(new byte[32])).setDataFilePath(data);
        hint.getPredicateBuilder().setColumn("id").getEqualToBuilder().getValueBuilder().setInt64Value(7);
        return hint.build();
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
    void sealsOriginalEqualityDependenciesWithoutAllowingOrdinaryAdmission() {
        String root = "s3://bucket/warehouse";
        var data = revision(StorageType.S3, "data-a");
        var base = ExactSourceReadContract.attachIceberg(split(URI), data, root);
        var original = new ExactObjectRevision(StorageType.S3, SCOPE, "warehouse/delete.parquet", "delete-a", SIZE);
        var evidence = IcebergEqualityDependency.newBuilder().setOriginalRevision(ObjectRevisionCodec.encode(original))
                .setContentSha256(ByteString.copyFrom(new byte[32])).addFields(IcebergEqualityPhysicalField.newBuilder()
                        .setFieldId(7).setDataColumn("old_id").setDeleteColumn("current_id"));
        var dependency = DeleteFileDetail.newBuilder().setDeleteType(DeleteFileType.DELETE_FILE_TYPE_EQUALITY)
                .setOpaqueLocation(root + "/delete.parquet").setFileSize(SIZE).setDataSequenceNumber(9)
                .addEqualityFieldIds(7).addEqualityFields("old_id").setEqualityDependency(evidence).build();
        var sealed = ExactSourceReadContract.sealIcebergEqualityCandidate(base, List.of(dependency));
        assertThat(sealed.getSplitId()).isNotEqualTo(base.getSplitId());
        assertThat(ExactSourceReadContract.inspectIcebergEqualityCandidate(sealed)).isEqualTo(data);
        assertThatThrownBy(() -> ExactSourceReadContract.require(sealed)).hasMessageContaining("dependent files");
        var request = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_READ, new byte[]{1})
                .addSplits(sealed);
        request.getResourceGrantBuilder().setObjectStoreReadBytes(2 * SIZE);
        assertThat(IcebergEqualityReadContract.requireTask(request.build())).isEqualTo(sealed);
        assertThat(CanonicalTaskRequests.requiresOriginalWorkerPlacement(request.build())).isTrue();
        request.getResourceGrantBuilder().setObjectStoreReadBytes(2 * SIZE - 1);
        assertThatThrownBy(() -> IcebergEqualityReadContract.requireTask(request.build()))
                .hasMessageContaining("original I/O grant");
        request.getResourceGrantBuilder().setObjectStoreReadBytes(2 * SIZE);
        assertThatThrownBy(() -> IcebergEqualityReadContract.requireTask(request.clone().addSplits(sealed).build()))
                .hasMessageContaining("original I/O grant");
        var offScope = base.toBuilder().setSourceId("lake.db.different").build();
        assertThatThrownBy(() -> IcebergEqualityReadContract.requireTask(request.clone().addSplits(offScope).build()))
                .hasMessageContaining("original retained source");
        assertThatThrownBy(() -> ExactSourceReadContract.sealIcebergEqualityCandidate(base,
                List.of(dependency, dependency))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExactSourceReadContract.sealIcebergEqualityCandidate(base,
                List.of(dependency.toBuilder().setOpaqueLocation(root + "-sibling/delete.parquet").build())))
                .isInstanceOf(IllegalArgumentException.class);

        var tampered = sealed.toBuilder();
        tampered.getFileDetailBuilder().getIcebergBuilder()
                .getDeleteFilesBuilder(0).getEqualityDependencyBuilder().getOriginalRevisionBuilder()
                .setVersionId("delete-b");
        assertThatThrownBy(() -> ExactSourceReadContract.inspectIcebergEqualityCandidate(tampered.build()))
                .isInstanceOf(IllegalArgumentException.class);
        var positionRevision = new ExactObjectRevision(
                StorageType.S3, SCOPE, "warehouse/position.parquet", "position-a", SIZE);
        var position = DeleteFileDetail.newBuilder().setDeleteType(DeleteFileType.DELETE_FILE_TYPE_POSITION)
                .setOpaqueLocation(root + "/position.parquet").setRecordCount(1)
                .setFileSize(SIZE).setDataSequenceNumber(9);
        position.getPositionDependencyBuilder().setOriginalRevision(ObjectRevisionCodec.encode(positionRevision))
                .setContentSha256(ByteString.copyFrom(new byte[32])).setDataRecordCount(5);
        var mixed = ExactSourceReadContract.sealIcebergMixedCandidate(base, List.of(dependency, position.build()));
        assertThat(ExactSourceReadContract.inspectIcebergMixedCandidate(mixed)).isEqualTo(data);
        assertThat(mixed.getSplitId()).isNotEqualTo(sealed.getSplitId());
        var externalBinding = org.pangrova.protocol.v2.ExternalIcebergReadRegistration.newBuilder()
                .setExternalRoot(root).setRegistrationId("fixture-registration")
                .setRegistrationSha256(ByteString.copyFrom(new byte[32])).build();
        var external = ExactSourceReadContract.sealExternalIcebergMixedCandidate(
                base, List.of(dependency, position.build()), externalBinding);
        assertThat(external.getSplitId()).isEqualTo(
                "exact-source-v1:843338c716905cd31ba3ddaed4c6a5c1783cc28ba6dc1f654028ecd7dd4450ef");
        assertThat(external.getExternalIcebergRead().getExternalRoot()).isEqualTo(root);
        var otherLiteral = ExactSourceReadContract.sealExternalIcebergMixedCandidate(
                base, List.of(dependency, position.build()), externalBinding.toBuilder().setExternalRoot(root + "/")
                        .build());
        assertThat(otherLiteral.getExternalIcebergRead().getExternalRoot()).isEqualTo(root + "/");
        assertThat(otherLiteral.getSplitId()).isNotEqualTo(external.getSplitId());
        assertThat(ExactSourceReadContract.inspectExternalIcebergMixedCandidate(external)).isEqualTo(data);
        assertThat(external.getExactSourceRevision()).isEqualTo(mixed.getExactSourceRevision());
        assertThat(external.getSplitId()).isNotEqualTo(mixed.getSplitId());
        assertThatThrownBy(() -> ExactSourceReadContract.inspectIcebergMixedCandidate(external))
                .hasMessageContaining("independently qualified reader");
        assertThatThrownBy(() -> ExactSourceReadContract.require(external))
                .hasMessageContaining("independently qualified reader");
        assertThatThrownBy(() -> ExactSourceReadContract.inspectExternalIcebergMixedCandidate(external.toBuilder()
                .setExternalIcebergRead(externalBinding.toBuilder().setRegistrationId("another-registration")).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExactSourceReadContract.require(mixed)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ExactSourceReadContract.inspectIcebergEqualityCandidate(mixed))
                .isInstanceOf(IllegalArgumentException.class);
        var mixedRequest = request.clone().clearSplits().addSplits(mixed).build();
        assertThatThrownBy(() -> CanonicalTaskRequests.requireTaskReadersSupported(mixedRequest))
                .hasMessageContaining("bounded original READ grant");
        var granted = mixedRequest.toBuilder();
        granted.getResourceGrantBuilder().setObjectStoreReadBytes(3 * SIZE).setNativeMemoryBytes(4096);
        assertThat(IcebergMixedReadContract.requireTask(granted.build(), 1, 1024)).isEqualTo(mixed);
        assertThatThrownBy(() -> IcebergMixedReadContract.requireTask(granted.build(), 1024, 1024))
                .hasMessageContaining("bounded original READ grant");
        granted.getResourceGrantBuilder().setObjectStoreReadBytes(6 * SIZE);
        assertThatThrownBy(() -> IcebergMixedReadContract.requireTask(granted.clone().addSplits(mixed).build(),
                1, 1024)).hasMessageContaining("original decoder grant");
        granted.getResourceGrantBuilder().setObjectStoreReadBytes(3 * SIZE - 1);
        assertThatThrownBy(() -> IcebergMixedReadContract.requireTask(granted.build(), 1, 1024))
                .hasMessageContaining("original I/O grant");
        assertThatThrownBy(() -> ExactSourceReadContract.sealIcebergMixedCandidate(base,
                List.of(position.build(), dependency))).isInstanceOf(IllegalArgumentException.class);
        var worker = new WorkerExecutionIdentity("11111111-1111-1111-1111-111111111111",
                "22222222-2222-2222-2222-222222222222");
        var tenant = mixedRequest.getSecurity().getTenantId();
        var cohort = IcebergMixedReadQualification.cohort(mixed, tenant, worker);
        var qualification = new IcebergMixedReadQualification(
                java.util.Set.of(cohort), "a".repeat(64), "b".repeat(64));
        granted.getResourceGrantBuilder().setObjectStoreReadBytes(3 * SIZE).setNativeMemoryBytes(8L * 1024 * 1024);
        granted.getAttemptBuilder().setWorkerExecutionIdentity(worker.toProto());
        assertThat(qualification.requireOriginalTask(granted.build(), worker)).isEqualTo(mixed);
        CanonicalTaskRequests.requireTaskReadersSupported(granted.build());
        var differentWorker = new WorkerExecutionIdentity(worker.admissionDomainId(),
                "33333333-3333-3333-3333-333333333333");
        granted.getAttemptBuilder().setWorkerExecutionIdentity(differentWorker.toProto());
        assertThatThrownBy(() -> qualification.requireOriginalTask(granted.build(), differentWorker))
                .hasMessageContaining("accepted Worker cohort");
        assertThatThrownBy(() -> new IcebergMixedReadQualification(
                java.util.Set.of("ICEBERG112:EQUALITY_READ_V1:" + "a".repeat(64)), "a".repeat(64), "b".repeat(64)))
                .isInstanceOf(IllegalArgumentException.class);
        var changedMixed = mixed.toBuilder();
        changedMixed.getFileDetailBuilder().getIcebergBuilder().getDeleteFilesBuilder(1)
                .getPositionDependencyBuilder().getOriginalRevisionBuilder().setVersionId("position-b");
        assertThatThrownBy(() -> ExactSourceReadContract.inspectIcebergMixedCandidate(changedMixed.build()))
                .isInstanceOf(IllegalArgumentException.class);
        position.getPositionDependencyBuilder().clearDataRecordCount();
        assertThatThrownBy(() -> ExactSourceReadContract.sealIcebergMixedCandidate(base,
                List.of(dependency, position.build()))).isInstanceOf(IllegalArgumentException.class);

        tampered.getFileDetailBuilder().getIcebergBuilder().clearDeleteFiles();
        assertThatThrownBy(() -> ExactSourceReadContract.require(tampered.build()))
                .hasMessageContaining("identity differs");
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

    @Test
    void exactPaimonFileCommitsPhysicalDeclarationButKeepsNativeAdmissionClosed() {
        var legacy = paimonSplit();
        var original = revision(StorageType.S3, "version-a");
        var exact = ExactSourceReadContract.attach(legacy, original);
        assertThat(DataSplitProtoCodec.requireStableSplitId(exact)).isEqualTo(exact.getSplitId());
        assertThat(ExactSourceReadContract.require(exact)).isEqualTo(original);
        assertThat(ExactSourceReadContract.attach(exact, original)).isEqualTo(exact);
        var detail = exact.getFileDetail();
        var scan = detail.getPhysicalFileScan();
        // Changing the otherwise well-shaped physical declaration invalidates
        // the exact identity, even though the generic physical path is unchanged.
        var changed = scan.toBuilder().setPhysicalRows(2).setRowEnd(2).build();
        var level = detail.getPaimon().getLsmLevels(0);
        var shape = detail.toBuilder().setPhysicalFileScan(changed).setPaimon(detail.getPaimon().toBuilder()
                .setLsmLevels(0, level.toBuilder().setTotalRecordCount(2)
                        .setFiles(0, level.getFiles(0).toBuilder().setScan(changed)))).build();
        assertThatThrownBy(() -> ExactSourceReadContract.require(DataSplitProtoCodec.withFileDetail(exact, shape)))
                .hasMessageContaining("identity differs");
        var partition = exact.getPartitionValues(0);
        var moved = exact.toBuilder().setPartitionValues(0, partition.toBuilder()
                .setValue(partition.getValue().toBuilder().setStringValue("east"))).build();
        assertThatThrownBy(() -> ExactSourceReadContract.require(moved)).hasMessageContaining("identity differs");
        assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(exact))
                .hasMessageContaining("qualified version-aware Native reader");
        var request = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_READ, new byte[]{1});
        assertThatThrownBy(() -> CanonicalTaskRequests.validateForAdmission(request.clone().addSplits(exact).build()))
                .hasMessageContaining("qualified version-aware Native reader");
        assertThatThrownBy(() -> ExactSourceReadContract.requireOrdinaryReaderSupported(
                exact.toBuilder().clearExactSourceRevision().build())).hasMessageContaining("lacks its exact");
    }

    @Test
    void onlyTheOriginalPaimonPublicationRootEntersTheVersionedS3ReadRoute() {
        var raw = paimonSplit();
        var receipt = revision(StorageType.S3, "version-a");
        var root = "s3://bucket/warehouse";
        var split = ExactSourceReadContract.attachPaimon(raw, receipt, root);
        assertThat(ExactSourceReadContract.require(split)).isEqualTo(receipt);
        assertThatCode(() -> ExactSourceReadContract.requireTaskReaderSupported(split, TaskKind.TASK_KIND_READ))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> ExactSourceReadContract.requireTaskReaderSupported(split, TaskKind.TASK_KIND_WRITE))
                .hasMessageContaining("qualified version-aware");
        assertThatThrownBy(() -> ExactSourceReadContract.require(split.toBuilder().clearPaimonExactTableRoot().build()))
                .hasMessageContaining("identity differs");
        assertThatThrownBy(() -> ExactSourceReadContract.require(split.toBuilder().setIcebergExactTableRoot(root).build()))
                .hasMessageContaining("conflicting");
    }

    @Test
    void privatePhysicalLocatorRequiresOriginalPaimonWholeFilePublication() {
        var scope = ExactSourceReadContract.PhysicalLocatorPublication.forSelectedSource(
                "PAIMON", "s3://bucket/warehouse", SCOPE);
        var receipt = revision(StorageType.S3, "version-a");
        var candidate = ExactSourceReadContract.attach(paimonSplit(), receipt);
        var exact = ExactSourceReadContract.attachPaimon(paimonSplit(), receipt, "s3://bucket/warehouse");
        assertThat(scope.scopeProfile()).isEqualTo(ExactSourceReadContract.PAIMON_REVISION_PROFILE);
        assertThat(scope.requireReceipt(exact)).isEqualTo(receipt);
        assertThat(exact.getFileDetail().getPhysicalFileScan().getPhysicalRows()).isOne();
        assertThatThrownBy(() -> scope.requireReceipt(candidate)).hasMessageContaining("qualified publication");
        var iceberg = ExactSourceReadContract.attachIceberg(split(URI), receipt, "s3://bucket/warehouse");
        assertThatThrownBy(() -> scope.requireReceipt(iceberg)).hasMessageContaining("qualified publication");
        assertThatThrownBy(() -> ExactSourceReadContract.PhysicalLocatorPublication.forSelectedSource(
                "LANCE", "s3://bucket/warehouse", SCOPE)).hasMessageContaining("own exact physical-locator domain");
        assertThatThrownBy(() -> new ExactSourceReadContract.PhysicalLocatorPublication(
                ConnectorFormat.PAIMON, StorageType.OSS, ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                "oss://bucket/warehouse", SCOPE)).hasMessageContaining("Unsupported physical-locator");
    }

    @Test
    void rejectsUnqualifiedPaimonDependentInputsAndReadModes() {
        var legacy = paimonSplit();
        var receipt = revision(StorageType.S3, "version-a");
        var detail = legacy.getFileDetail();
        var paimon = detail.getPaimon();
        var scan = detail.getPhysicalFileScan();
        var level = paimon.getLsmLevels(0);
        for (var invalid : java.util.List.of(
                detail.toBuilder().setFileFormat(FileFormat.FILE_FORMAT_ORC).build(),
                detail.toBuilder().setPaimon(paimon.toBuilder().setNeedsMerge(true)).build(),
                detail.toBuilder().setPaimon(paimon.toBuilder().setDeletionVectorsEnabled(true)).build(),
                detail.toBuilder().setPaimon(paimon.toBuilder().setReadMode(
                        PaimonReadMode.PAIMON_READ_MODE_INCREMENTAL)).build(),
                detail.toBuilder().setPaimon(paimon.toBuilder().addPrimaryKeys("id")).build(),
                detail.toBuilder().setPhysicalFileScan(scan.toBuilder().setRowStart(1)).build(),
                detail.toBuilder().setSchemaDescriptorRef(1).build(),
                detail.toBuilder().setPaimon(paimon.toBuilder().addLsmLevels(level)).build(),
                detail.toBuilder().setPaimon(paimon.toBuilder().setLsmLevels(0,
                        level.toBuilder().setFiles(0, level.getFiles(0).toBuilder()
                                .setOpaqueLocation("s3://bucket/warehouse/other.parquet")))).build())) {
            assertThatThrownBy(() -> ExactSourceReadContract.attach(
                    DataSplitProtoCodec.withFileDetail(legacy, invalid), receipt))
                    .hasMessageContaining("whole append-only Parquet");
        }
        assertThatThrownBy(() -> ExactSourceReadContract.attach(
                legacy.toBuilder().addPartitionValues(legacy.getPartitionValues(0)).build(), receipt))
                .hasMessageContaining("whole append-only Parquet");
        assertThatThrownBy(() -> ExactSourceReadContract.attach(
                legacy.toBuilder().setCatalog(legacy.getCatalog().toBuilder().setConnectorProvider("iceberg"))
                        .build(), receipt)).hasMessageContaining("matching catalog deployment");
    }

    @Test
    void logicalLancePartitionKeepsItsManifestIdentitySeparateFromObjectReceipt() {
        var partition = lanceSplit();
        assertThat(partition.getFileDetail().getFileFormat()).isEqualTo(FileFormat.FILE_FORMAT_LANCE);
        assertThat(partition.getOpaqueLocation()).isEqualTo("s3://bucket/warehouse/dataset");
        assertThat(partition.getLength()).isZero();
        assertThat(partition.hasExactSourceRevision()).isFalse();
        assertThat(ExactSourceReadContract.publicationScope(partition)).isEmpty();
        assertThat(DataSplitProtoCodec.requireStableSplitId(partition)).isEqualTo(partition.getSplitId());
    }

    private static DataSplit lanceSplit() {
        var datasetUri = "s3://bucket/warehouse/dataset";
        byte[] manifestBytes = new byte[32];
        manifestBytes[0] = 1;
        byte[] schemaBytes = new byte[32];
        schemaBytes[0] = 2;
        var scan = ScanPartitionDetail.newBuilder()
                .setPartitionId(1).setPhysicalRows(100)
                .setManifestSha256(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(manifestBytes)).build())
                .setPhysicalSchemaSha256(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(schemaBytes)).build())
                .setAcceptedSnapshot(AcceptedSourceSnapshotRef.newBuilder().build())
                .build();
        var detail = FileSplitDetail.newBuilder()
                .setFileFormat(FileFormat.FILE_FORMAT_LANCE)
                .setScanPartition(scan).build();
        var dataObjectId = "table-5:5:1";
        return DataSplit.newBuilder()
                .setSplitId(DataSplitProtoCodec.stableSplitId("lance", "lake.db.records",
                        "5", dataObjectId, datasetUri, 0, 0))
                .setConnectorId("lance").setSourceId("lake.db.records")
                .setSourceSnapshot("5")
                .setDataObjectId(dataObjectId).setOpaqueLocation(datasetUri)
                .setLength(0)
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("lake")
                        .setCatalogIncarnationId("instance").setCatalogRevision(1)
                        .setConnectorProvider("lance")
                        .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32])))
                .setFileDetail(detail).build();
    }

    private static DataSplit paimonSplit() {
        var scan = PhysicalFileScanDetail.newBuilder().setPhysicalRows(1).setRowEnd(1).setFileSchemaId(2)
                .setSchemaEvolution(SchemaEvolution.getDefaultInstance()).build();
        var file = PhysicalFileReference.newBuilder().setOpaqueLocation(URI).setFileSize(SIZE)
                .setFileFormat(FileFormat.FILE_FORMAT_PARQUET).setScan(scan).setMaxSequenceNumber(1);
        var paimon = PaimonSplitDetail.newBuilder().setReadMode(PaimonReadMode.PAIMON_READ_MODE_APPEND)
                .setSnapshotId(1).setMergeEngine(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE)
                .setChangelogProducer(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE)
                .setMergePolicy(PaimonMergePolicy.getDefaultInstance()).addLsmLevels(
                        LsmLevelDetail.newBuilder().setLevel(0).setTotalRecordCount(1).addFiles(file));
        var detail = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setPaimon(paimon).setPhysicalFileScan(scan).build();
        return DataSplitProtoCodec.buildFileSplit(new DataSplitProtoCodec.FileSplitInput(
                "paimon", "lake.db.records", "1", URI, URI, 0, SIZE, Map.of("region", "west"), detail))
                .toBuilder().setCatalog(split(URI).getCatalog().toBuilder().setConnectorProvider("paimon")).build();
    }

    private static ExactObjectRevision revision(StorageType provider, String version) {
        return new ExactObjectRevision(provider, SCOPE, KEY, version, SIZE);
    }

    @Test
    void externallyMarkedOssMixedReadRequiresItsOwnExactWorkerAndRegistrationCohort() {
        String root = "oss://bucket/warehouse";
        var data = revision(StorageType.OSS, "original-data");
        var base = ExactSourceReadContract.attachIceberg(split(root + "/file.parquet"), data, root);
        var equalityRevision = new ExactObjectRevision(
                StorageType.OSS, SCOPE, "warehouse/equality.parquet", "original-equality", SIZE);
        var positionRevision = new ExactObjectRevision(
                StorageType.OSS, SCOPE, "warehouse/position.parquet", "original-position", SIZE);
        var equality = DeleteFileDetail.newBuilder().setDeleteType(DeleteFileType.DELETE_FILE_TYPE_EQUALITY)
                .setOpaqueLocation(root + "/equality.parquet").setFileSize(SIZE).setDataSequenceNumber(2)
                .addEqualityFieldIds(7).addEqualityFields("id")
                .setEqualityDependency(IcebergEqualityDependency.newBuilder()
                        .setOriginalRevision(ObjectRevisionCodec.encode(equalityRevision))
                        .setContentSha256(ByteString.copyFrom(new byte[32]))
                        .addFields(IcebergEqualityPhysicalField.newBuilder().setFieldId(7)
                                .setDataColumn("id").setDeleteColumn("id"))).build();
        var position = DeleteFileDetail.newBuilder().setDeleteType(DeleteFileType.DELETE_FILE_TYPE_POSITION)
                .setOpaqueLocation(root + "/position.parquet").setFileSize(SIZE)
                .setDataSequenceNumber(2).setRecordCount(1);
        position.getPositionDependencyBuilder().setOriginalRevision(ObjectRevisionCodec.encode(positionRevision))
                .setContentSha256(ByteString.copyFrom(new byte[32])).setDataRecordCount(5);
        var deletes = List.of(equality, position.build());
        var marker = org.pangrova.protocol.v2.ExternalIcebergReadRegistration.newBuilder()
                .setExternalRoot(root).setRegistrationId("fixture-registration")
                .setRegistrationSha256(ByteString.copyFrom(new byte[32]));
        var external = ExactSourceReadContract.sealExternalIcebergMixedCandidate(base, deletes, marker.build());
        var managed = ExactSourceReadContract.sealIcebergMixedCandidate(base, deletes);
        var request = CanonicalTaskRequestTestFixture.builder("task", "query", TaskKind.TASK_KIND_READ, new byte[]{1})
                .addSplits(external);
        request.getResourceGrantBuilder().setObjectStoreReadBytes(3 * SIZE).setNativeMemoryBytes(8L * 1024 * 1024);
        var worker = new WorkerExecutionIdentity("11111111-1111-1111-1111-111111111111",
                "22222222-2222-2222-2222-222222222222");
        request.getAttemptBuilder().setWorkerExecutionIdentity(worker.toProto());
        String tenant = request.getSecurity().getTenantId();
        var managedRole = new IcebergMixedReadQualification(
                java.util.Set.of(IcebergMixedReadQualification.cohort(managed, tenant, worker)),
                "a".repeat(64), "b".repeat(64));
        var externalRole = new IcebergMixedReadQualification(
                java.util.Set.of(IcebergMixedReadQualification.externalCohort(external, tenant, worker)),
                "a".repeat(64), "b".repeat(64));

        assertThat(externalRole.hasExternalCohorts()).isTrue();
        assertThat(managedRole.hasExternalCohorts()).isFalse();
        assertThatCode(() -> CanonicalTaskRequests.validateForAdmission(request.build()))
                .doesNotThrowAnyException();
        assertThat(externalRole.requireOriginalExternalTask(request.build(), worker)).isEqualTo(external);
        assertThat(externalRole.supports(managed, tenant, worker)).isFalse();
        assertThat(managedRole.supportsExternal(external, tenant, worker)).isFalse();
        assertThat(externalRole.supportsExternal(external, "different-tenant", worker)).isFalse();
        assertThatThrownBy(() -> managedRole.requireOriginalExternalTask(request.build(), worker))
                .hasMessageContaining("accepted Worker cohort");
        assertThatThrownBy(() -> CanonicalTaskRequests.requireTaskReadersSupported(request.build()))
                .isInstanceOf(IllegalArgumentException.class);
        var later = new WorkerExecutionIdentity(worker.admissionDomainId(),
                "33333333-3333-3333-3333-333333333333");
        var restarted = request.clone();
        restarted.getAttemptBuilder().setWorkerExecutionIdentity(later.toProto());
        assertThatThrownBy(() -> externalRole.requireOriginalExternalTask(restarted.build(), later))
                .hasMessageContaining("accepted Worker cohort");
        var other = ExactSourceReadContract.sealExternalIcebergMixedCandidate(
                base, deletes, marker.setRegistrationId("other-registration").build());
        assertThatThrownBy(() -> externalRole.requireOriginalExternalTask(
                request.clone().clearSplits().addSplits(other).build(), worker))
                .hasMessageContaining("accepted Worker cohort");
        var combined = request.clone().addSplits(managed);
        combined.getResourceGrantBuilder().setObjectStoreReadBytes(6 * SIZE);
        assertThatThrownBy(() -> CanonicalTaskRequests.validateForAdmission(combined.build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> externalRole.requireOriginalExternalTask(combined.build(), worker))
                .hasMessageContaining("original retained source");
    }

    @Test
    void typedTerminalExactSourceCannotBorrowGeneratedOverlayOrSinkReadGrants() {
        var exact = ExactSourceReadContract.attachIceberg(split(URI), revision(StorageType.S3, "version"),
                "s3://bucket/warehouse");
        var schema = io.substrait.proto.NamedStruct.newBuilder().addNames("id")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder()
                        .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(io.substrait.proto.Type.newBuilder().setI64(io.substrait.proto.Type.I64.newBuilder()
                                .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED))));
        var read = io.substrait.proto.ReadRel.newBuilder().setBaseSchema(schema)
                .setNamedTable(io.substrait.proto.ReadRel.NamedTable.newBuilder()
                        .addAllNames(List.of("lake", "db", "records")));
        var plan = io.substrait.proto.Plan.newBuilder()
                .setVersion(org.pangrova.protocol.substrait.SubstraitProtocolVersion.build())
                .addRelations(io.substrait.proto.PlanRel.newBuilder().setRoot(io.substrait.proto.RelRoot.newBuilder()
                        .setInput(io.substrait.proto.Rel.newBuilder().setRead(read)).addNames("id"))).build();
        var projection = org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.physicalProjection(plan);
        var task = org.pangrova.protocol.v2.TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_BACKGROUND_EXPORT)
                .addSplits(exact).addOperatorBindings(org.pangrova.protocol.v2.OperatorBinding.newBuilder()
                        .setResources(org.pangrova.protocol.v2.OperatorResourceRequirement.newBuilder()
                                .setObjectStoreReadBytes(100))
                        .setOutputArtifact(org.pangrova.protocol.v2.ArtifactWriteBinding.newBuilder()
                                .addTabularOutputLogicalTypes(org.pangrova.protocol.v2.ResultColumnLogicalType
                                        .getDefaultInstance())))
                .addOperatorBindings(org.pangrova.protocol.v2.OperatorBinding.newBuilder()
                        .setResources(org.pangrova.protocol.v2.OperatorResourceRequirement.newBuilder()
                                .setObjectStoreReadBytes(70)));
        task.getResourceGrantBuilder().setObjectStoreReadBytes(SIZE + 170);
        assertThatCode(() -> org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.requireRetainedReadBudget(
                task.build(), projection)).doesNotThrowAnyException();
        task.getResourceGrantBuilder().setObjectStoreReadBytes(SIZE + 169);
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.requireRetainedReadBudget(
                task.build(), projection)).hasMessageContaining("bounded exact-read grant");
        task.getResourceGrantBuilder().setObjectStoreReadBytes(SIZE);
        assertThatThrownBy(() -> org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec.requireRetainedReadBudget(
                task.build(), projection)).hasMessageContaining("bounded exact-read grant");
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
