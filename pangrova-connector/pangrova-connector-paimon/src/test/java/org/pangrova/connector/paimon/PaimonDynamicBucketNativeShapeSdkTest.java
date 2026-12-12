package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.index.HashBucketAssigner;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.DynamicBucketRowKeyExtractor;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonSplit;
import org.pangrova.connector.paimon.handle.PaimonTableHandle;
import org.pangrova.connector.paimon.scan.PaimonDataFileExtractor;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.v2.PaimonChangelogProducer;
import org.pangrova.protocol.v2.PaimonMergeEngine;
import org.pangrova.protocol.v2.PaimonReadMode;
import org.pangrova.protocol.v2.PhysicalFileReference;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.apache.paimon.index.HashIndexFile.HASH_INDEX;
import static org.assertj.core.api.Assertions.assertThat;

/** Official single-writer dynamic assignment, index reopening and ordinary Native input shape. */
class PaimonDynamicBucketNativeShapeSdkTest {
    private static final Identifier TABLE = Identifier.create("db", "dynamic_native_shape");
    private static final int TARGET_ROWS_PER_BUCKET = 4;
    private static final int MAX_BUCKETS = 16;

    @TempDir Path directory;

    @Test
    void reopensOfficialDynamicBucketAssignmentsAndPreservesEveryNativeLsmMember() throws Exception {
        var options = new Options();
        options.setString("warehouse", directory.resolve("warehouse").toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.STRING()).primaryKey("id").option("bucket", "-1")
                    .option("file.format", "parquet").option("write-only", "true")
                    .option("dynamic-bucket.target-row-num", Integer.toString(TARGET_ROWS_PER_BUCKET))
                    .option("dynamic-bucket.max-buckets", Integer.toString(MAX_BUCKETS)).build(), false);

            var initial = new LinkedHashMap<Long, String>();
            for (long id = 1; id <= 24; id++) {
                initial.put(id, "original-" + id);
            }
            var buckets = write(catalog, initial, RowKind.INSERT);
            Set<Integer> actualBuckets = Set.copyOf(buckets.values());
            assertThat(actualBuckets).hasSizeGreaterThan(1);
            var first = reload(catalog).latestSnapshot().orElseThrow();
            assertOfficialIndex(catalog, first, actualBuckets);

            var replacement = new LinkedHashMap<Long, String>();
            initial.keySet().forEach(id -> replacement.put(id, "replacement-" + id));
            assertThat(write(catalog, replacement, RowKind.UPDATE_AFTER)).isEqualTo(buckets);
            var second = reload(catalog).latestSnapshot().orElseThrow();
            assertThat(second.id()).isEqualTo(first.id() + 1);
            assertOfficialIndex(catalog, second, actualBuckets);

            verifyRead(catalog, first, initial, actualBuckets);
            verifyRead(catalog, second, replacement, actualBuckets);
        }
    }

    private Map<Long, Integer> write(Catalog catalog, Map<Long, String> rows, RowKind kind) throws Exception {
        var table = reload(catalog);
        assertThat(table.bucketMode()).isEqualTo(BucketMode.HASH_DYNAMIC);
        assertThat(table.coreOptions().writeOnly()).isTrue();
        String user = "official-dynamic-" + UUID.randomUUID();
        var assigner = new HashBucketAssigner(table.snapshotManager(), user, table.store().newIndexFileHandler(),
                1, 1, 0, TARGET_ROWS_PER_BUCKET, MAX_BUCKETS);
        var extractor = new DynamicBucketRowKeyExtractor(table.schema());
        var assignments = new LinkedHashMap<Long, Integer>();
        try (var io = new IOManagerImpl(directory.resolve(user).toString());
                var writer = table.newWrite(user); var commit = table.newCommit(user)) {
            writer.withIOManager(io);
            for (var entry : rows.entrySet()) {
                var row = GenericRow.ofKind(kind, entry.getKey(), BinaryString.fromString(entry.getValue()));
                extractor.setRecord(row);
                int bucket = assigner.assign(extractor.partition(), extractor.trimmedPrimaryKey().hashCode());
                assertThat(bucket).isBetween(0, MAX_BUCKETS - 1);
                assignments.put(entry.getKey(), bucket);
                writer.write(row, bucket);
            }
            var messages = writer.prepareCommit();
            assertThat(messages).isNotEmpty();
            assigner.prepareCommit(BatchWriteBuilder.COMMIT_IDENTIFIER);
            commit.commit(messages);
        }
        return assignments;
    }

    private static void assertOfficialIndex(Catalog catalog, Snapshot snapshot, Set<Integer> buckets)
            throws Exception {
        var table = reload(catalog);
        assertThat(snapshot.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
        assertThat(snapshot.indexManifest()).isNotNull();
        var indexes = table.store().newIndexFileHandler().scan(snapshot, HASH_INDEX);
        assertThat(indexes).extracting(entry -> entry.bucket()).containsExactlyInAnyOrderElementsOf(buckets);
        for (var entry : indexes) {
            assertThat(entry.partition()).isEqualTo(BinaryRow.EMPTY_ROW);
            var paths = table.store().pathFactory().indexFileFactory(entry.partition(), entry.bucket());
            var path = Path.of(paths.toPath(entry.indexFile()).toUri());
            assertThat(Files.isRegularFile(path)).isTrue();
            assertThat(Files.size(path)).isPositive().isEqualTo(entry.indexFile().fileSize());
        }
    }

    private static void verifyRead(Catalog catalog, Snapshot snapshot, Map<Long, String> expected,
            Set<Integer> buckets) throws Exception {
        var table = reload(catalog);
        assertThat(table.snapshotManager().snapshot(snapshot.id()).uuid()).isEqualTo(snapshot.uuid());
        var selected = table.copy(Map.of("scan.snapshot-id", Long.toString(snapshot.id())));
        var builder = selected.newReadBuilder();
        var plan = builder.newScan().plan();
        var official = new HashMap<String, SdkMember>();
        for (var split : plan.splits()) {
            var data = (DataSplit) split;
            assertThat(data.deletionFiles()).isEmpty();
            for (var file : data.dataFiles()) {
                assertThat(official.put(PaimonDataFileExtractor.buildFilePath(data, file),
                        new SdkMember(data.bucket(), file))).isNull();
            }
        }
        assertThat(official.values().stream().map(SdkMember::bucket).collect(Collectors.toSet()))
                .isEqualTo(buckets);
        var rows = new HashMap<Long, String>();
        try (var reader = builder.newRead().createReader(plan).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                assertThat(rows.put(row.getLong(0), row.getString(1).toString())).isNull();
            }
        }
        assertThat(rows).isEqualTo(expected);
        verifyNativeShape(catalog, snapshot, official);
    }

    private static void verifyNativeShape(Catalog catalog, Snapshot snapshot, Map<String, SdkMember> official)
            throws Exception {
        var remaining = new HashMap<>(official);
        try (var registry = new PaimonSplitRegistry()) {
            var metadata = new PaimonMetadata(catalog, "dynamic_fixture", registry);
            var session = new ReadSession();
            metadata.beginQuery(session);
            var table = (PaimonTableHandle) metadata.getTableHandle(
                    session, new SchemaTableName("db", "dynamic_native_shape"));
            var binding = metadata.bindRead(session, table.withTimeTravelSnapshot(Long.toString(snapshot.id())));
            var source = new PaimonSplitManager(metadata.getCatalogName(), catalog, registry).getBoundSplits(null, session, metadata,
                    binding, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard());
            try {
                while (!source.isFinished()) {
                    for (var next : source.getNextBatch(MAX_BUCKETS)) {
                        verifyNativeSplit((PaimonSplit) next, snapshot, remaining);
                    }
                }
            } finally {
                source.close();
            }
            metadata.validateReadBinding(session, binding);
        }
        assertThat(remaining).isEmpty();
    }

    private static void verifyNativeSplit(PaimonSplit split, Snapshot snapshot, Map<String, SdkMember> remaining) {
        var fileDetail = DataSplitProtoCodec.fileDetail(split.toDataSplit());
        var detail = fileDetail.getPaimon();
        assertThat(detail.getSnapshotId()).isEqualTo(snapshot.id());
        assertThat(detail.getReadMode()).isEqualTo(PaimonReadMode.PAIMON_READ_MODE_PRIMARY_KEY);
        assertThat(detail.getPrimaryKeysList()).containsExactly("id");
        assertThat(detail.getMergeEngine()).isEqualTo(PaimonMergeEngine.PAIMON_MERGE_ENGINE_DEDUPLICATE);
        assertThat(detail.getChangelogProducer()).isEqualTo(PaimonChangelogProducer.PAIMON_CHANGELOG_PRODUCER_NONE);
        assertThat(detail.getNeedsMerge()).isTrue();
        assertThat(detail.getDeletionVectorsEnabled()).isFalse();
        assertThat(detail.getLsmLevelsList()).isNotEmpty();
        for (var level : detail.getLsmLevelsList()) {
            for (var file : level.getFilesList()) {
                var expected = remaining.remove(file.getOpaqueLocation());
                assertThat(expected).isNotNull();
                assertThat(detail.getBucketId()).isEqualTo(expected.bucket());
                assertThat(level.getLevel()).isEqualTo(expected.file().level());
                verifyNativeFile(file, expected.file());
            }
        }
    }

    private static void verifyNativeFile(PhysicalFileReference actual, DataFileMeta expected) {
        assertThat(actual.getFileSize()).isEqualTo(expected.fileSize());
        assertThat(actual.getMinSequenceNumber()).isEqualTo(expected.minSequenceNumber());
        assertThat(actual.getMaxSequenceNumber()).isEqualTo(expected.maxSequenceNumber());
        var scan = actual.getScan();
        assertThat(scan.getFileSchemaId()).isEqualTo(expected.schemaId());
        assertThat(scan.getPhysicalRows()).isEqualTo(expected.rowCount());
        assertThat(scan.getRowStart()).isZero();
        assertThat(scan.getRowEnd()).isEqualTo(expected.rowCount());
        assertThat(scan.hasDeletionVector()).isFalse();
        assertThat(actual.hasExactRevision()).isFalse();
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private record SdkMember(int bucket, DataFileMeta file) {}

    private static final class ReadSession implements ConnectorSession, ConnectorQueryAuthority {
        @Override public String queryId() { return "paimon-dynamic-native-shape"; }
        @Override public boolean isClosed() { return false; }
        @Override public void requireDrained() { throw new AssertionError("Read planning cannot claim cleanup"); }
        @Override public ConnectorQueryOperation enterOperation() { return () -> {}; }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("dynamic_fixture"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.of(this); }
    }
}
