package org.pangrova.connector.paimon.statistics;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.stats.ColStats;
import org.apache.paimon.stats.Statistics;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.TableStatistics;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Real Paimon SDK ANALYZE snapshot and ordinary/historical schema projections. */
class PaimonTableStatisticsReaderTest {
    @TempDir java.nio.file.Path directory;
    private static final Identifier TABLE = Identifier.create("db", "events");

    @Test
    void readsOriginalAnalyzeStatisticsByStableFieldIdAcrossOrdinaryRename() throws Exception {
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), new Path(directory.toString()))) {
            var original = createTable(catalog);
            write(original, 7L, 9L);
            original = reload(catalog);
            var source = original.latestSnapshot().orElseThrow();
            try (var commit = original.newCommit("ordinary-analyze")) {
                commit.updateStatistics(new Statistics(source.id(), original.schema().id(), 2L, 32L,
                        Map.of("score", ColStats.<Long>newColStats(0, 2L, 7L, 9L, 0L, 8L, 8L))));
            }
            original = reload(catalog);
            var analyzed = original.latestSnapshot().orElseThrow();
            var originalSchema = original.schema();
            assertThat(analyzed.statistics()).isNotNull();
            var stored = original.store().newStatsFileHandler().readStats(analyzed).orElseThrow();
            assertThat(stored.schemaId()).isEqualTo(originalSchema.id());
            assertThat(stored.colStats()).containsKey("score");

            catalog.alterTable(TABLE, List.of(SchemaChange.renameColumn("score", "recorded_score"),
                    SchemaChange.addColumn("score", DataTypes.BIGINT())), false);
            var table = reload(catalog);
            assertThat(table.schema().id()).isGreaterThan(originalSchema.id());
            assertThat(table.latestSnapshot().orElseThrow().id()).isEqualTo(analyzed.id());

            var current = PaimonTableStatisticsReader.build(table, analyzed, table.rowType());
            assertThat(current.rowCount()).isEqualTo(2);
            assertThat(current.columnStats().get("recorded_score"))
                    .isEqualTo(new TableStatistics.ColumnStatistics(0L, 2L, 7L, 9L, 8.0));
            assertThat(current.columnStats().get("score")).isEqualTo(TableStatistics.ColumnStatistics.UNKNOWN);
            var historical = PaimonTableStatisticsReader.build(table, analyzed, originalSchema.logicalRowType());
            assertThat(historical.columnStats().get("score")).isEqualTo(current.columnStats().get("recorded_score"));
            assertThat(historical.columnStats()).doesNotContainKey("recorded_score");

            var reader = table.newReadBuilder().withProjection(new int[]{1, 2});
            var scores = new ArrayList<Long>();
            try (var rows = reader.newRead().createReader(reader.newScan().plan()).toCloseableIterator()) {
                while (rows.hasNext()) {
                    var row = rows.next();
                    scores.add(row.getLong(0));
                    assertThat(row.isNullAt(1)).isTrue();
                }
            }
            assertThat(scores).containsExactlyInAnyOrder(7L, 9L);
        }
    }

    @Test
    void preservesSnapshotRecordEstimateWhenOptionalAnalyzeStatisticsAreUnavailable() throws Exception {
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), new Path(directory.toString()))) {
            var table = createTable(catalog);
            write(table, 7L, 9L);
            table = reload(catalog);
            var snapshot = table.latestSnapshot().orElseThrow();
            var observed = PaimonTableStatisticsReader.build(table, snapshot, table.rowType());
            assertThat(observed.rowCount()).isEqualTo(2);
            assertThat(observed.columnStats()).containsEntry("id", TableStatistics.ColumnStatistics.UNKNOWN)
                    .containsEntry("score", TableStatistics.ColumnStatistics.UNKNOWN);
        }
    }

    @Test
    void reportsColumnBoundsOnlyForTheAnalyzedDataSnapshot() throws Exception {
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), new Path(directory.toString()))) {
            var table = createTable(catalog);
            write(table, 7L, 9L);
            table = reload(catalog);
            var original = table.latestSnapshot().orElseThrow();
            var collected = new Statistics(original.id(), table.schema().id(), 2L, 32L,
                    Map.of("score", ColStats.<Long>newColStats(0, 2L, 7L, 9L, 0L, 8L, 8L)));
            try (var commit = table.newCommit("initial-analyze")) {
                commit.updateStatistics(collected);
            }
            table = reload(catalog);
            var analyzed = table.latestSnapshot().orElseThrow();

            write(table, 99L);
            table = reload(catalog);
            var appended = table.latestSnapshot().orElseThrow();
            assertThat(appended.statistics()).isNotNull().isEqualTo(analyzed.statistics());
            var reader = table.newReadBuilder().withProjection(new int[]{1});
            var scores = new ArrayList<Long>();
            try (var rows = reader.newRead().createReader(reader.newScan().plan()).toCloseableIterator()) {
                while (rows.hasNext()) scores.add(rows.next().getLong(0));
            }
            assertThat(scores).containsExactlyInAnyOrder(7L, 9L, 99L);
            var current = PaimonTableStatisticsReader.build(table, appended, table.rowType());
            assertThat(current.rowCount()).isEqualTo(3);
            assertThat(current.columnStats()).containsEntry("score", TableStatistics.ColumnStatistics.UNKNOWN);
            var historical = PaimonTableStatisticsReader.build(table, analyzed, table.rowType());
            assertThat(historical.columnStats()).containsEntry("score",
                    new TableStatistics.ColumnStatistics(0L, 2L, 7L, 9L, 8.0));

            // A delayed ANALYZE can commit a file collected before the intervening append.
            try (var commit = table.newCommit("delayed-analyze")) {
                commit.updateStatistics(collected);
            }
            table = reload(catalog);
            var delayed = table.latestSnapshot().orElseThrow();
            assertThat(PaimonTableStatisticsReader.build(table, delayed, table.rowType()).columnStats())
                    .containsEntry("score", TableStatistics.ColumnStatistics.UNKNOWN);

            try (var commit = table.newCommit("fresh-analyze")) {
                commit.updateStatistics(new Statistics(delayed.id(), table.schema().id(), 3L, 48L,
                        Map.of("score", ColStats.<Long>newColStats(0, 3L, 7L, 99L, 0L, 8L, 8L))));
            }
            table = reload(catalog);
            var fresh = table.latestSnapshot().orElseThrow();
            assertThat(PaimonTableStatisticsReader.build(table, fresh, table.rowType()).columnStats())
                    .containsEntry("score", new TableStatistics.ColumnStatistics(0L, 3L, 7L, 99L, 8.0));
        }
    }

    private static FileStoreTable createTable(FileSystemCatalog catalog) throws Exception {
        catalog.createDatabase("db", false);
        catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                .column("score", DataTypes.BIGINT()).option("bucket", "-1").option("file.format", "parquet").build(),
                false);
        return reload(catalog);
    }

    private static FileStoreTable reload(FileSystemCatalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static void write(FileStoreTable table, long... scores) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
            for (long score : scores) {
                writer.write(GenericRow.of(score, score));
            }
            commit.commit(writer.prepareCommit());
        }
    }
}
