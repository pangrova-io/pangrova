package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.crosspartition.GlobalIndexAssigner;
import org.apache.paimon.crosspartition.IndexBootstrap;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary SDK global-primary-key bucket effects after a true cross-partition update. */
class PaimonKeyDynamicCompactionTest {
    private static final Identifier TABLE = Identifier.create("db", "global_keys");

    @TempDir Path warehouse;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void compactsAllCurrentGlobalKeyPartitionsWithoutChangingHistoricalReadSelection(boolean writeOnly) throws Exception {
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("value", DataTypes.STRING()).column("region", DataTypes.STRING())
                    .partitionKeys("region").primaryKey("id").option("bucket", "-1")
                    .option("merge-engine", "deduplicate").option("write-only", Boolean.toString(writeOnly)).option("compaction.min.file-num", "2").build(), false);
            exercise(catalog, writeOnly);
        }
    }

    private void exercise(Catalog catalog, boolean writeOnly) throws Exception {
        assertThat(reload(catalog).bucketMode()).isEqualTo(BucketMode.KEY_DYNAMIC);
        append(reload(catalog), 1, "east-before", "east");
        var initial = reload(catalog).latestSnapshot().orElseThrow();
        append(reload(catalog), 1, "east-current", "east");
        append(reload(catalog), 2, "west-before", "west");
        append(reload(catalog), 2, "west-current", "west");
        append(reload(catalog), 1, "west-moved", "west");
        append(reload(catalog), 3, "east-new", "east");
        var expected = Map.of(1L, "west-moved:west", 2L, "west-current:west", 3L, "east-new:east");
        assertThat(rows(reload(catalog))).isEqualTo(expected);
        catalog.alterTable(TABLE, SchemaChange.setOption("scan.snapshot-id", Long.toString(initial.id())), false);
        FileStoreTable current = reload(catalog);
        var parent = current.latestSnapshot().orElseThrow();
        assertThat(rows(current)).isEqualTo(Map.of(1L, "east-before:east"));
        assertThat(rows(current.copy(Map.of("scan.snapshot-id", Long.toString(parent.id()))))).isEqualTo(expected);
        var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1,
                PaimonReadBinder.version(current, parent).token());
        var metadata = new PaimonMetadata(catalog, "global_fixture", new PaimonSplitRegistry());
        var result = metadata.executeCompaction(null, Map.of("arg0", "db.global_keys"), run).get(0);

        FileStoreTable after = reload(catalog);
        assertThat(after.coreOptions().writeOnly()).isEqualTo(writeOnly);
        var compacted = after.latestSnapshot().orElseThrow();
        assertThat(result.getString("compaction_observation")).isEqualTo("COMMITTED");
        assertThat(result.getLong("planned_buckets")).isEqualTo(2L);
        assertThat(result.getLong("committed_snapshot_id")).isEqualTo(compacted.id());
        assertThat(result.getLong("files_compacted")).isGreaterThanOrEqualTo(4L);
        assertThat(result.getLong("files_produced")).isEqualTo(2L);
        assertThat(rows(after)).isEqualTo(Map.of(1L, "east-before:east"));
        assertThat(rows(after.copy(Map.of("scan.snapshot-id", Long.toString(parent.id()))))).isEqualTo(expected);
        assertThat(rows(after.copy(Map.of("scan.snapshot-id", Long.toString(compacted.id()))))).isEqualTo(expected);
        assertThat(after.snapshotManager().snapshot(initial.id()).uuid()).isEqualTo(initial.uuid());

        // The direct SDK write fixture bootstraps its index from latest,
        // independently of the persisted historical query startup selection.
        var writeOptions = new HashMap<String, String>();
        writeOptions.put("scan.snapshot-id", null);
        writeOptions.put("scan.mode", "latest");
        append(after.copyWithoutTimeTravel(writeOptions), 2, "north-moved", "north");
        var laterTable = reload(catalog);
        var later = laterTable.latestSnapshot().orElseThrow();
        assertThat(laterTable.coreOptions().writeOnly()).isEqualTo(writeOnly);
        assertThat(rows(laterTable.copy(Map.of("scan.snapshot-id", Long.toString(later.id())))))
                .isEqualTo(Map.of(1L, "west-moved:west", 2L, "north-moved:north", 3L, "east-new:east"));
        var replay = new PaimonMetadata(catalog, "global_fixture", new PaimonSplitRegistry())
                .executeCompaction(null, Map.of("arg0", "db.global_keys"), run).get(0);
        assertThat(replay.getLong("committed_snapshot_id")).isEqualTo(compacted.id());
        assertThat(replay.getLong("files_compacted")).isEqualTo(result.getLong("files_compacted"));
        assertThat(replay.getLong("files_produced")).isEqualTo(result.getLong("files_produced"));
        assertThat(reload(catalog).latestSnapshot().orElseThrow().uuid()).isEqualTo(later.uuid());
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private void append(FileStoreTable table, long id, String value, String region) throws Exception {
        String user = "fixture-" + UUID.randomUUID();
        var writeTable = table.copy(Map.of("write-only", "true"));
        var executor = Executors.newSingleThreadExecutor();
        try (var io = new IOManagerImpl(warehouse.resolve(user).toString());
             var writer = writeTable.newWrite(user);
             var commit = writeTable.newCommit(user);
             var assigner = new GlobalIndexAssigner(table)) {
            assigner.open(64L * 1024 * 1024, executor, io, 1, 0, (row, bucket) -> {
                try {
                    writer.write(row, bucket);
                } catch (Exception failure) {
                    throw new IllegalStateException("Cannot write SDK-assigned global key", failure);
                }
            });
            if (table.latestSnapshot().isPresent()) {
                try (var keys = new IndexBootstrap(table).bootstrap(1, 0).toCloseableIterator()) {
                    while (keys.hasNext()) assigner.bootstrapKey(keys.next());
                }
            }
            assigner.endBoostrap(false);
            assigner.processInput(GenericRow.of(id, BinaryString.fromString(value), BinaryString.fromString(region)));
            commit.commit(writer.prepareCommit());
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static Map<Long, String> rows(FileStoreTable table) throws Exception {
        var builder = table.newReadBuilder();
        Map<Long, String> result = new HashMap<>();
        try (var iterator = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (iterator.hasNext()) {
                var row = iterator.next();
                String value = row.getString(1).toString() + ":" + row.getString(2).toString();
                assertThat(result.put(row.getLong(0), value)).isNull();
            }
        }
        return result;
    }
}
