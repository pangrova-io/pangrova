package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.index.HashBucketAssigner;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.DynamicBucketRowKeyExtractor;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary SDK dynamic bucket maintenance, independent of a query's historical read selection. */
class PaimonDynamicBucketCompactionTest {
    private static final Identifier TABLE = Identifier.create("db", "dynamic_buckets");

    @TempDir Path warehouse;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void compactsOriginalCurrentDynamicBucketsInsteadOfHistoricalQuerySplits(boolean writeOnly) throws Exception {
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.STRING()).column("region", DataTypes.STRING())
                    .partitionKeys("region").primaryKey("region", "id").option("bucket", "-1")
                    .option("write-only", Boolean.toString(writeOnly)).option("compaction.min.file-num", "2").option("scan.snapshot-id", "1").build(), false);
            exercise(catalog, writeOnly);
        }
    }

    private static void exercise(Catalog catalog, boolean writeOnly) throws Exception {
        assertThat(reload(catalog).bucketMode()).isEqualTo(BucketMode.HASH_DYNAMIC);
        append(reload(catalog), 1, "east-before", "east");
        var initial = reload(catalog).latestSnapshot().orElseThrow();
        append(reload(catalog), 1, "east-current", "east");
        append(reload(catalog), 2, "west-before", "west");
        append(reload(catalog), 2, "west-current", "west");
        FileStoreTable current = reload(catalog);
        var parent = current.latestSnapshot().orElseThrow();
        var expected = Map.of(1L, "east-current", 2L, "west-current");
        assertThat(rows(current)).isEqualTo(Map.of(1L, "east-before"));
        assertThat(rows(current.copy(Map.of("scan.snapshot-id", Long.toString(parent.id()))))).isEqualTo(expected);
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1,
                PaimonReadBinder.version(current, parent).token());
        var metadata = new PaimonMetadata(catalog, "dynamic_fixture", new PaimonSplitRegistry());
        var result = metadata.executeCompaction(null, Map.of("arg0", "db.dynamic_buckets"), run).get(0);

        FileStoreTable after = reload(catalog);
        assertThat(after.coreOptions().writeOnly()).isEqualTo(writeOnly);
        var compacted = after.latestSnapshot().orElseThrow();
        assertThat(result.getString("compaction_observation")).isEqualTo("COMMITTED");
        assertThat(result.getLong("planned_buckets")).isEqualTo(2L);
        assertThat(result.getLong("committed_snapshot_id")).isEqualTo(compacted.id());
        assertThat(result.getLong("files_compacted")).isGreaterThanOrEqualTo(4L);
        assertThat(result.getLong("files_produced")).isEqualTo(2L);
        assertThat(rows(after)).isEqualTo(Map.of(1L, "east-before"));
        assertThat(rows(after.copy(Map.of("scan.snapshot-id", Long.toString(parent.id()))))).isEqualTo(expected);
        assertThat(rows(after.copy(Map.of("scan.snapshot-id", Long.toString(compacted.id()))))).isEqualTo(expected);
        assertThat(after.snapshotManager().snapshot(initial.id()).uuid()).isEqualTo(initial.uuid());

        append(after, 3, "north-current", "north");
        var laterTable = reload(catalog);
        assertThat(laterTable.coreOptions().writeOnly()).isEqualTo(writeOnly);
        var later = laterTable.latestSnapshot().orElseThrow();
        assertThat(rows(laterTable.copy(Map.of("scan.snapshot-id", Long.toString(later.id())))))
                .isEqualTo(Map.of(1L, "east-current", 2L, "west-current", 3L, "north-current"));
        var replay = new PaimonMetadata(catalog, "dynamic_fixture", new PaimonSplitRegistry())
                .executeCompaction(null, Map.of("arg0", "db.dynamic_buckets"), run).get(0);
        assertThat(replay.getLong("committed_snapshot_id")).isEqualTo(compacted.id());
        assertThat(replay.getLong("planned_buckets")).isEqualTo(result.getLong("planned_buckets"));
        assertThat(replay.getLong("files_compacted")).isEqualTo(result.getLong("files_compacted"));
        assertThat(replay.getLong("files_produced")).isEqualTo(result.getLong("files_produced"));
        assertThat(reload(catalog).latestSnapshot().orElseThrow().uuid()).isEqualTo(later.uuid());
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static void append(FileStoreTable table, long id, String value, String region) throws Exception {
        var writeTable = table.copy(Map.of("write-only", "true"));
        String user = "fixture-" + UUID.randomUUID();
        var extractor = new DynamicBucketRowKeyExtractor(writeTable.schema());
        var assigner = new HashBucketAssigner(writeTable.snapshotManager(), user,
                writeTable.store().newIndexFileHandler(), 1, 1, 0, 100, 16);
        var row = GenericRow.of(id, BinaryString.fromString(value), BinaryString.fromString(region));
        extractor.setRecord(row);
        int bucket = assigner.assign(extractor.partition(), extractor.trimmedPrimaryKey().hashCode());
        try (var writer = writeTable.newWrite(user); var commit = writeTable.newCommit(user)) {
            writer.write(row, bucket);
            var messages = writer.prepareCommit();
            assigner.prepareCommit(BatchWriteBuilder.COMMIT_IDENTIFIER);
            commit.commit(messages);
        }
    }

    private static Map<Long, String> rows(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        Map<Long, String> result = new HashMap<>();
        try (var iterator = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (iterator.hasNext()) {
                var row = iterator.next();
                assertThat(result.put(row.getLong(0), row.getString(1).toString())).isNull();
            }
        }
        return result;
    }
}
