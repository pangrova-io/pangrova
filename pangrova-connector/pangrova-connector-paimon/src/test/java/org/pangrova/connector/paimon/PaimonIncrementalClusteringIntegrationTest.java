package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.cluster.IncrementalClusterManager;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Official Paimon clustering must not be reported as ordinary unsorted file merging. */
class PaimonIncrementalClusteringIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "clustered_append");
    private static final Map<String, String> COMPACT = Map.of("arg0", "db.clustered_append");

    @TempDir java.nio.file.Path directory;

    @ParameterizedTest
    @ValueSource(strings = {"local-sort", "global-sort"})
    void ordinaryCompactPreservesRowsAndPublishesSdkClusteredLevel(String mode) throws Exception {
        verify(() -> new FileSystemCatalog(new LocalFileIO(), new Path(directory.toString())), mode);
    }

    static void verify(Supplier<Catalog> catalogs, String mode) throws Exception {
        ConnectorMaintenanceRun run;
        long source;
        Map<String, Set<String>> chosen = new HashMap<>();
        Map<String, Integer> levels = new HashMap<>();
        Map<String, List<Long>> selectedRows = new HashMap<>();
        Map<String, List<Long>> expected;
        Set<String> originalFiles;
        try (var catalog = catalogs.get()) {
            catalog.createDatabase("db", false);
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                    .column("region", DataTypes.STRING()).column("rank", DataTypes.BIGINT()).partitionKeys("region")
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option(CoreOptions.CLUSTERING_INCREMENTAL.key(), "true")
                    .option(CoreOptions.CLUSTERING_COLUMNS.key(), "rank,id")
                    // The official local-sort mode orders the keys lexicographically even with a configured curve.
                    .option(CoreOptions.CLUSTERING_STRATEGY.key(), mode.equals("local-sort") ? "zorder" : "order")
                    .option(CoreOptions.CLUSTERING_INCREMENTAL_MODE.key(), mode)
                    .option(CoreOptions.CLUSTERING_INCREMENTAL_OPTIMIZE_WRITE.key(), "false")
                    .option(CoreOptions.NUM_SORTED_RUNS_COMPACTION_TRIGGER.key(), "2")
                    .option(CoreOptions.NUM_LEVELS.key(), "3").build(), false);
            for (long key : List.of(8L, 1L, 5L, 2L)) append(reload(catalog), key);
            var table = reload(catalog);
            var snapshot = table.latestSnapshot().orElseThrow();
            source = snapshot.id();
            expected = rows(table);
            assertThat(expected).containsOnlyKeys("east", "west");
            assertThat(expected.get("east")).containsExactlyInAnyOrder(8L, 1L, 5L, 2L);
            assertThat(expected.get("west")).containsExactlyInAnyOrder(18L, 11L, 15L, 12L);
            originalFiles = files(table);
            assertThat(originalFiles).hasSize(8);
            // Independent official SDK planner chooses its actual minor-compaction levels and input files.
            var units = new IncrementalClusterManager(table).createCompactUnits(false);
            assertThat(units).hasSize(2);
            for (var entry : units.entrySet()) {
                String region = entry.getKey().getString(0).toString();
                var unit = entry.getValue();
                var names = fileNames(unit.files());
                assertThat(names).hasSizeGreaterThanOrEqualTo(2);
                chosen.put(region, names);
                levels.put(region, unit.outputLevel());
                selectedRows.put(region, selectedRows(table, names));
            }
            run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "coordinator", 1,
                    PaimonReadBinder.version(table, snapshot).token());
        }
        long published;
        long produced;
        long compacted;
        try (var catalog = catalogs.get(); var registry = new PaimonSplitRegistry()) {
            var metadata = new PaimonMetadata(catalog, "clustered", registry);
            var result = metadata.executeCompaction(null, COMPACT, run).get(0);
            var table = reload(catalog);
            var current = table.latestSnapshot().orElseThrow();
            published = current.id();
            assertThat(published).isEqualTo(source + 1);
            assertThat(current.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
            assertThat(result.getString("compaction_observation")).isEqualTo("COMMITTED");
            assertThat(result.getLong("committed_snapshot_id")).isEqualTo(published);
            assertThat(result.getLong("planned_buckets")).isEqualTo(2);
            compacted = result.getLong("files_compacted");
            produced = result.getLong("files_produced");
            assertThat(compacted).isEqualTo(chosen.values().stream().mapToLong(Set::size).sum());
            assertThat(produced).isPositive();
            var historical = table.copy(Map.of("scan.snapshot-id", Long.toString(source)));
            assertRows(historical, expected);
            assertThat(files(historical)).isEqualTo(originalFiles);
            assertRows(table, expected);
            verifyClusteredFiles(table, chosen, levels, selectedRows, originalFiles);
        }
        try (var catalog = catalogs.get(); var registry = new PaimonSplitRegistry()) {
            append(reload(catalog), 19);
            var latest = reload(catalog).latestSnapshot().orElseThrow();
            var replay = new PaimonMetadata(catalog, "clustered", registry).executeCompaction(null, COMPACT, run).get(0);
            assertThat(replay.getLong("committed_snapshot_id")).isEqualTo(published);
            assertThat(replay.getLong("files_compacted")).isEqualTo(compacted);
            assertThat(replay.getLong("files_produced")).isEqualTo(produced);
            var table = reload(catalog);
            assertThat(table.latestSnapshot().orElseThrow().uuid()).isEqualTo(latest.uuid());
            assertRows(table.copy(Map.of("scan.snapshot-id", Long.toString(published))), expected);
        }
    }

    private static void verifyClusteredFiles(FileStoreTable table, Map<String, Set<String>> chosen,
            Map<String, Integer> levels, Map<String, List<Long>> selectedRows, Set<String> originalFiles)
            throws Exception {
        var allChosen = new HashSet<String>();
        chosen.values().forEach(allChosen::addAll);
        var untouched = new HashSet<>(originalFiles);
        untouched.removeAll(allChosen);
        var observed = new HashMap<String, List<Long>>();
        for (var split : table.newScan().plan().splits().stream().map(DataSplit.class::cast).toList()) {
            String region = split.partition().getString(0).toString();
            for (var file : split.dataFiles()) {
                assertThat(allChosen).doesNotContain(file.fileName());
                if (untouched.remove(file.fileName())) continue;
                assertThat(file.level()).isEqualTo(levels.get(region));
                List<Long> physical = readFile(table, split, file);
                assertThat(physical).isSortedAccordingTo(Comparator.<Long>comparingLong(value -> value % 3)
                        .thenComparingLong(Long::longValue));
                observed.computeIfAbsent(region, ignored -> new ArrayList<>()).addAll(physical);
            }
        }
        assertThat(untouched).isEmpty();
        assertThat(observed).containsOnlyKeys(selectedRows.keySet().toArray(String[]::new));
        selectedRows.forEach((region, ids) -> assertThat(observed.get(region)).containsExactlyInAnyOrderElementsOf(ids));
    }

    private static List<Long> selectedRows(FileStoreTable table, Set<String> selected) throws Exception {
        var ids = new ArrayList<Long>();
        for (var split : table.newScan().plan().splits().stream().map(DataSplit.class::cast).toList()) {
            for (var file : split.dataFiles()) {
                if (selected.contains(file.fileName())) ids.addAll(readFile(table, split, file));
            }
        }
        return ids;
    }

    private static List<Long> readFile(FileStoreTable table, DataSplit split, DataFileMeta file) throws Exception {
        var ids = new ArrayList<Long>();
        try (var reader = table.newRead().createReader(split.filterDataFile(file::equals).orElseThrow())
                .toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                assertThat(row.getRowKind()).isEqualTo(RowKind.INSERT);
                assertThat(row.getLong(2)).isEqualTo(row.getLong(0) % 3);
                ids.add(row.getLong(0));
            }
        }
        return ids;
    }

    private static Set<String> files(FileStoreTable table) {
        return fileNames(table.newScan().plan().splits().stream().map(DataSplit.class::cast)
                .flatMap(split -> split.dataFiles().stream()).toList());
    }

    private static Set<String> fileNames(List<DataFileMeta> files) {
        Set<String> names = new HashSet<>();
        for (var file : files) assertThat(names.add(file.fileName())).isTrue();
        return names;
    }

    private static void assertRows(FileStoreTable table, Map<String, List<Long>> expected) throws Exception {
        var actual = rows(table);
        assertThat(actual.keySet()).isEqualTo(expected.keySet());
        expected.forEach((region, ids) -> assertThat(actual.get(region)).containsExactlyInAnyOrderElementsOf(ids));
    }

    private static Map<String, List<Long>> rows(FileStoreTable table) throws Exception {
        var result = new HashMap<String, List<Long>>();
        try (var reader = table.newRead().createReader(table.newScan().plan()).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                assertThat(row.getRowKind()).isEqualTo(RowKind.INSERT);
                result.computeIfAbsent(row.getString(1).toString(), ignored -> new ArrayList<>()).add(row.getLong(0));
            }
        }
        return result;
    }

    private static void append(FileStoreTable table, long key) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.write(GenericRow.of(key, BinaryString.fromString("east"), key % 3));
            writer.write(GenericRow.of(key + 10, BinaryString.fromString("west"), (key + 10) % 3));
            commit.commit(writer.prepareCommit());
        }
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }
}
