package org.pangrova.connector.iceberg;

import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.google.protobuf.ByteString;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.SnapshotRelation;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.index.IcebergSnapshotAwareMetadata;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.index.NativeIndexSourceReadEquivalence;
import org.pangrova.protocol.index.NativeIndexSourceReadEquivalence.Input;
import org.pangrova.protocol.index.NativeIndexSourceReadEquivalence.Result;
import org.pangrova.protocol.source.CanonicalConnectorSplit;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real pinned SDK manifests and versioned OSS SDK data. Not a public reuse or cloud-service claim. */
class IcebergNativeIndexReuseProofTest {
    private static final String ROOT = "oss://fixture-bucket/root";
    private static final String CATALOG = "idx";
    private static final String TABLE = "items";
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "label", Types.StringType.get()));
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }
        @Override public String getUser() { return "index-owner"; }
        @Override public Optional<String> getCatalog() { return Optional.of(CATALOG); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() {
            return Map.of("queryId", "reuse-proof", "tenant_id", "tenant");
        }
    };

    @TempDir Path directory;

    @Test
    @Timeout(120)
    void exactUnchangedInputQualifiesButRevisionVisibilitySchemaAndLineageChangesDoNot() throws Exception {
        var warehouse = Files.createDirectory(directory.resolve("warehouse"));
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString());
                var ca = new TestTlsAuthority(directory);
                var wire = new OssVersionedObjectFixture(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("index-source-reuse", "localhost", false)), bytes -> {
                            var crc = new CRC64();
                            crc.update(bytes, 0, bytes.length);
                            return crc.getValue();
                        });
                var provider = IcebergRetainedFileIOTest.provider(TestHttpsEndpoint.trustContext(ca.root()))) {
            catalog.createNamespace(Namespace.of("db"));
            Table table = catalog.createTable(TableIdentifier.of("db", TABLE), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            ObjectLocation location = ObjectLocation.forRoot(ExactSourceReadContract.REVISION_PROFILE,
                    StorageType.OSS, ROOT, wire.endpoint(), "cn-hangzhou", Map.of(),
                    Map.of("path-style-access", "true"));
            ObjectStoreAccessor accessor = provider.accessor(location.profile());
            var deployment = deployment(location);
            var metadata = new IcebergMetadata(catalog, CATALOG);
            var splits = new IcebergSplitManager(CATALOG, catalog, new IcebergExpressionToSubstrait());
            var history = new IcebergSnapshotAwareMetadata(catalog, "db", TABLE);
            var pins = new IcebergSnapshotPinProvider(catalog);

            var a = createObject(table, accessor, location, "a", 1, 2, 3);
            table.newFastAppend().appendFile(a.file()).commit();
            String s1 = retain(table, pins, 1);
            var first = observe(metadata, splits, deployment, s1);
            var prior = input(first, a, 1);

            var b = createObject(table, accessor, location, "b", 4, 5);
            table.newFastAppend().appendFile(b.file()).commit();
            String s2 = retain(table, pins, 2);
            var second = observe(metadata, splits, deployment, s2);
            var next = input(second, a, 2);
            assertThat(first.splits()).containsOnlyKeys(a.file().location());
            assertThat(second.splits()).containsOnlyKeys(a.file().location(), b.file().location());
            var relation = verifyForwardAppend(history, s1, s2, a, b);
            assertThat(prior.split().getSplitId()).isNotEqualTo(next.split().getSplitId());
            verifyContractEvidence(prior, next, second, a, b, deployment, relation);

            // Real old/current exact provider reads are independent of the
            // manifest path string. The immutable provider receipt is from PUT.
            var tls = TestHttpsEndpoint.trustContext(ca.root());
            assertThat(rows(tls, location, a)).containsExactly(1L, 2L, 3L);
            assertThat(rows(tls, location, b)).containsExactly(4L, 5L);
            assertThat(wire.historicalObject("/fixture-bucket/" + a.revision().objectKey(),
                    a.revision().versionId())).isPresent();

            // Actual abandoned/side lineage retains A's physical data identity
            // but cannot authorize a forward incremental publication.
            table.manageSnapshots().createBranch("alternative", Long.parseLong(s1)).commit();
            var alternate = createObject(table, accessor, location, "alternate", 8);
            table.newFastAppend().toBranch("alternative").appendFile(alternate.file()).commit();
            table.refresh();
            String branch = Long.toString(table.refs().get("alternative").snapshotId());
            pins.pinSnapshot(CATALOG, "db", TABLE, branch, new SnapshotPinOwner("index-1", 3, "branch"));
            table.refresh();
            var side = observe(metadata, splits, deployment, branch);
            assertThat(history.relation(s2, branch)).isEqualTo(SnapshotRelation.DIVERGED);
            assertThat(NativeIndexSourceReadEquivalence.compare(next, input(side, a, 3),
                    history.relation(s2, branch))).isEqualTo(Result.NON_FORWARD_SNAPSHOT);

            // This deliberately conservative cohort requires the complete
            // selected declaration, not merely matching indexed field names.
            table.updateSchema().addColumn("extra", Types.StringType.get()).commit();
            var c = createObject(table, accessor, location, "c", 9);
            table.newFastAppend().appendFile(c.file()).commit();
            String s3 = retain(table, pins, 4);
            var third = observe(metadata, splits, deployment, s3);
            var beforeSchema = input(second, b, 2);
            var afterSchema = input(third, b, 4);
            assertThat(beforeSchema.index().sourceSchemaFingerprint())
                    .isEqualTo(afterSchema.index().sourceSchemaFingerprint());
            assertThat(NativeIndexSourceReadEquivalence.compare(beforeSchema, afterSchema, history.relation(s2, s3)))
                    .isEqualTo(Result.SELECTED_SCHEMA_CHANGED);

            // A physical rewrite carries the same logical rows but produces
            // a different immutable file and locator domain.
            var rewritten = createObject(table, accessor, location, "rewritten-b", 4, 5);
            table.newRewrite().rewriteFiles(Set.of(b.file()), Set.of(rewritten.file())).commit();
            String s4 = retain(table, pins, 5);
            var fourth = observe(metadata, splits, deployment, s4);
            assertThat(fourth.splits()).doesNotContainKey(b.file().location());
            assertThat(fourth.splits()).containsKey(rewritten.file().location());
            assertThat(rows(tls, location, rewritten)).containsExactly(4L, 5L);
            assertThat(NativeIndexSourceReadEquivalence.compare(afterSchema, input(fourth, rewritten, 5),
                    history.relation(s3, s4))).isEqualTo(Result.SOURCE_READ_CHANGED);

            // A position delete changes A's logical rows without changing the
            // data path, and therefore is not reusable on this first cohort.
            var beforeDelete = input(fourth, a, 5);
            var delete = writePositionDelete(table, accessor, location, a.file().location());
            table.newRowDelta().addDeletes(delete).commit();
            String s5 = retain(table, pins, 6);
            var fifth = observe(metadata, splits, deployment, s5);
            var deleted = rawInput(fifth, a.file().location(), 6);
            var deleteAdvance = history.observeAdvance(s4, s5);
            // A path-only delta says nothing changed, but the actual selected
            // delete dependency makes a previous retrieval segment unsafe.
            assertThat(deleteAdvance.delta().added()).isEmpty();
            assertThat(deleteAdvance.delta().removed()).isEmpty();
            assertThat(deleted.split().getFileDetail().getIceberg().getDeleteFilesList())
                    .singleElement().satisfies(file -> assertThat(file.getOpaqueLocation()).isEqualTo(delete.location()));
            assertThatThrownBy(() -> ExactSourceReadContract.attach(deleted.split(), a.revision()))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(NativeIndexSourceReadEquivalence.compare(beforeDelete, deleted, deleteAdvance.relation()))
                    .isEqualTo(Result.ROW_VISIBILITY_UNQUALIFIED);

            verifySameKeyVersionDrift(accessor, location, a, prior, next,
                    second.splits().get(a.file().location()), history.relation(s1, s2));
            assertThat(rows(tls, location, a)).containsExactly(1L, 2L, 3L);
            pins.validateSnapshotPin(CATALOG, "db", TABLE, s1, new SnapshotPinOwner("index-1", 1, "attempt-1"));
            pins.validateSnapshotPin(CATALOG, "db", TABLE, s2, new SnapshotPinOwner("index-1", 2, "attempt-2"));
            assertThat(wire.requests()).noneMatch(request -> "DELETE".equals(request.method()));
        }
    }

    private static SnapshotRelation verifyForwardAppend(IcebergSnapshotAwareMetadata history,
            String s1, String s2, RetainedData a, RetainedData b) {
        var advance = history.observeAdvance(s1, s2);
        assertThat(advance.relation()).isEqualTo(SnapshotRelation.LEFT_ANCESTOR);
        assertThat(advance.targetFiles()).extracting(org.pangrova.connector.api.index.SnapshotDataFile::path)
                .containsExactlyInAnyOrder(a.file().location(), b.file().location());
        assertThat(advance.delta().added()).extracting(org.pangrova.connector.api.index.SnapshotDataFile::path)
                .containsExactly(b.file().location());
        assertThat(advance.delta().removed()).isEmpty();
        return advance.relation();
    }

    private static void verifyContractEvidence(Input prior, Input next, Observed second,
            RetainedData a, RetainedData b, CatalogExecutionBinding deployment, SnapshotRelation relation) {
        assertThat(NativeIndexSourceReadEquivalence.compare(prior, next, relation))
                .isEqualTo(Result.EQUIVALENT_RETAINED_INPUT);
        assertThat(NativeIndexSourceReadEquivalence.compare(prior,
                new Input(next.index(), next.format(), prior.selection(), next.split()), relation))
                .isEqualTo(Result.SOURCE_SELECTION_UNQUALIFIED);
        assertThat(NativeIndexSourceReadEquivalence.compare(prior,
                rawInput(second, a.file().location(), 2), relation))
                .isEqualTo(Result.SOURCE_REVISION_UNQUALIFIED);
        assertThat(NativeIndexSourceReadEquivalence.compare(prior, input(second, b, 2),
                relation)).isEqualTo(Result.SOURCE_READ_CHANGED);
        var movedCatalog = second.splits().get(a.file().location()).toBuilder()
                .setCatalog(deployment.toBuilder().setCatalogRevision(2)).build();
        assertThat(NativeIndexSourceReadEquivalence.compare(prior, new Input(
                next.index(), next.format(), next.selection(), ExactSourceReadContract.attach(movedCatalog, a.revision())),
                relation)).isEqualTo(Result.SOURCE_READ_CHANGED);
        assertThat(NativeIndexSourceReadEquivalence.compare(prior,
                new Input(next.index(), next.format().toBuilder().setWriterBuildId("old-unqualified").build(),
                        next.selection(), next.split()), relation))
                .isEqualTo(Result.INDEX_CONTRACT_CHANGED);
    }

    private void verifySameKeyVersionDrift(ObjectStoreAccessor accessor, ObjectLocation location, RetainedData a,
            Input prior, Input next, DataSplit rawTarget, SnapshotRelation relation) throws IOException {
        // Even identical bytes and size at the same key are a different
        // object revision after another actual PUT acknowledgement.
        Path replacement = directory.resolve("a.parquet");
        ExactObjectRevision newRevision;
        try (var stream = Files.newInputStream(replacement)) {
            var response = accessor.put(location, "data/a.parquet", stream, Files.size(replacement),
                    "application/octet-stream");
            newRevision = location.exactRevision("data/a.parquet", response.immutableVersionId(),
                    Files.size(replacement));
        }
        assertThat(newRevision.versionId()).isNotEqualTo(a.revision().versionId());
        assertThat(newRevision.sizeBytes()).isEqualTo(a.revision().sizeBytes());
        assertThat(accessor.statRevision(location, newRevision).immutableVersionId())
                .isEqualTo(newRevision.versionId());
        assertThat(accessor.statRevision(location, a.revision()).immutableVersionId())
                .isEqualTo(a.revision().versionId());
        var wrongVersion = new Input(next.index(), next.format(), next.selection(),
                ExactSourceReadContract.attach(rawTarget, newRevision));
        assertThat(NativeIndexSourceReadEquivalence.compare(prior, wrongVersion, relation))
                .isEqualTo(Result.SOURCE_READ_CHANGED);
    }

    private static CatalogExecutionBinding deployment(ObjectLocation location) {
        return CatalogExecutionBinding.newBuilder().setCatalogName(CATALOG)
                .setConnectorProvider("iceberg").setCatalogIncarnationId("index-proof-catalog")
                .setCatalogRevision(1).setConfigurationFingerprint(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(ByteString.copyFrom(
                                java.util.HexFormat.of().parseHex(location.revisionScopeSha256())))).build();
    }

    private static String retain(Table table, IcebergSnapshotPinProvider pins, int generation) {
        table.refresh();
        String token = Long.toString(table.currentSnapshot().snapshotId());
        pins.pinSnapshot(CATALOG, "db", TABLE, token,
                new SnapshotPinOwner("index-1", generation, "attempt-" + generation));
        table.refresh();
        return token;
    }

    private record Observed(ConnectorReadSelection selection, Map<String, DataSplit> splits) {}

    private static Observed observe(IcebergMetadata metadata, IcebergSplitManager manager,
            CatalogExecutionBinding deployment, String snapshot) throws Exception {
        var handle = metadata.getTableHandle(SESSION, new SchemaTableName("db", TABLE))
                .withTimeTravelSnapshot(snapshot);
        var selection = metadata.bindRead(SESSION, handle);
        metadata.validateReadBinding(SESSION, selection);
        var source = manager.getBoundSplits(ConnectorTransactionHandle.empty(), SESSION, metadata,
                selection, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard());
        Map<String, DataSplit> result = new LinkedHashMap<>();
        try {
            while (!source.isFinished()) {
                for (var connectorSplit : source.getNextBatch(100)) {
                    var split = CanonicalConnectorSplit.from(connectorSplit).toBuilder()
                            .setCatalog(deployment).build();
                    assertThat(result.putIfAbsent(split.getDataObjectId(), split)).isNull();
                }
            }
        } finally {
            source.close();
        }
        metadata.validateReadBinding(SESSION, selection);
        return new Observed(selection, Map.copyOf(result));
    }

    private static Input input(Observed observed, RetainedData data, int generation) {
        var raw = rawInput(observed, data.file().location(), generation);
        assertThat(raw.split().getDataObjectId()).isEqualTo(raw.split().getOpaqueLocation());
        assertThat(raw.split().getStartOffset()).isZero();
        assertThat(raw.split().getLength()).isEqualTo(data.revision().sizeBytes());
        assertThat(raw.split().getFileDetail().getIceberg().getDataFileSizeBytes())
                .isEqualTo(data.revision().sizeBytes());
        return new Input(raw.index(), raw.format(), raw.selection(),
                ExactSourceReadContract.attach(raw.split(), data.revision()));
    }

    private static Input rawInput(Observed observed, String object, int generation) {
        var descriptor = new IndexDescriptor("index-1", "label_idx", CATALOG, "db", TABLE,
                List.of("label"), IndexType.INVERTED, Map.of("algorithm", "BM25", "analyzer", "standard-v1"),
                IndexState.READY, null, generation, Long.toString(observed.selection().snapshotId().orElseThrow()),
                null, Instant.EPOCH, Instant.EPOCH, "tenant").withSourceSchemaFingerprint(
                        IndexSchemaFingerprint.of(List.of("label"),
                                observed.selection().schemaIdentity().orElseThrow().fields()));
        return new Input(descriptor, BuiltInCapabilityCatalog.bm25ArtifactFormat(),
                observed.selection(), observed.splits().get(object));
    }

    private record RetainedData(DataFile file, ExactObjectRevision revision) {}

    private RetainedData createObject(Table table, ObjectStoreAccessor accessor, ObjectLocation location,
            String name, long... ids) throws IOException {
        var path = directory.resolve(name + ".parquet");
        writeParquet(path, table.schema(), ids);
        String relative = "data/" + name + ".parquet";
        ExactObjectRevision revision;
        try (var stream = Files.newInputStream(path)) {
            revision = accessor.putReservedRevision(location, relative, stream, Files.size(path),
                    "application/octet-stream");
        }
        var data = DataFiles.builder(table.spec()).withPath(ROOT + "/" + relative).withFormat("PARQUET")
                .withFileSizeInBytes(revision.sizeBytes()).withRecordCount(ids.length).build();
        return new RetainedData(data, revision);
    }

    private static void writeParquet(Path path, Schema schema, long... ids) throws IOException {
        try (var appender = Parquet.write(org.apache.iceberg.Files.localOutput(path.toFile())).schema(schema)
                .createWriterFunc(GenericParquetWriter::create).build()) {
            for (long id : ids) {
                var record = GenericRecord.create(schema);
                record.setField("id", id);
                record.setField("label", "row-" + id);
                appender.add(record);
            }
        }
    }

    private org.apache.iceberg.DeleteFile writePositionDelete(Table table, ObjectStoreAccessor accessor,
            ObjectLocation location, String target) throws IOException {
        Path local = directory.resolve("delete.parquet");
        org.apache.iceberg.deletes.PositionDeleteWriter<Record> writer = Parquet.writeDeletes(org.apache.iceberg.Files.localOutput(local.toFile()))
                .metricsConfig(MetricsConfig.forPositionDelete()).withSpec(table.spec()).buildPositionWriter();
        try (writer) {
            writer.write(PositionDelete.<Record>create().set(target, 1));
        }
        String relative = "data/delete.parquet";
        ExactObjectRevision receipt;
        try (var stream = Files.newInputStream(local)) {
            receipt = accessor.putReservedRevision(location, relative, stream, Files.size(local), "application/octet-stream");
        }
        return FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                .withPath(ROOT + "/" + relative).withFormat("PARQUET").withRecordCount(1)
                .withFileSizeInBytes(receipt.sizeBytes()).build();
    }

    private static List<Long> rows(SSLContext tls, ObjectLocation location, RetainedData object) throws IOException {
        String uri = object.file().location();
        try (var io = IcebergRetainedFileIO.open(ROOT, location, IcebergRetainedFileIOTest.provider(tls),
                Map.of(uri, object.revision()), 256, 4);
                org.apache.iceberg.io.CloseableIterable<Record> result = Parquet.read(io.newInputFile(uri, object.revision().sizeBytes())).project(SCHEMA)
                        .createReaderFunc(schema -> GenericParquetReaders.buildReader(SCHEMA, schema)).build()) {
            List<Long> ids = new ArrayList<>();
            for (Record row : result) {
                ids.add((Long) row.getField("id"));
                assertThat(row.getField("label")).isEqualTo("row-" + row.getField("id"));
            }
            return ids;
        }
    }
}
