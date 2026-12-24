package org.pangrova.connector.iceberg;

import org.pangrova.connector.iceberg.index.IcebergFileStatistics;
import org.pangrova.connector.iceberg.write.IcebergDeleteWriter;
import org.pangrova.connector.api.index.statistics.FileColumnStatistics;
import org.pangrova.connector.api.enums.ColumnComparisonOperator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises selected file evidence, including real Parquet bounds and Iceberg deletion vectors. */
class IcebergFileStatisticsTest {

    @TempDir
    Path warehouse;

    private Catalog catalog;

    private static final String CATALOG_NAME = "stats_reader_catalog";
    private static final String NAMESPACE = "stats_reader_db";

    private static final Schema TEST_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));

    @BeforeEach
    void setUp() {
        HadoopTestGuard.assumeHadoopCompatible();
        catalog = buildHadoopCatalog();
        if (catalog instanceof SupportsNamespaces ns) {
            ns.createNamespace(Namespace.of(NAMESPACE));
        }
    }

    @Test
    void liveRowCount_noDeletes_returnsFullRecordCount() {
        Table table = createV3Table("live_no_deletes");
        writeDataFile(table, 10);

        FileScanTask task = singleScanTask(table);
        long live = fileStats(table, task).rowCount();

        assertThat(live).isEqualTo(10L);
        assertThat(task.deletes()).isEmpty();
    }

    @Test
    void liveRowCount_withDvDeletes_subtractsDeletedPositions() {
        Table table = createV3Table("live_with_dv");
        String dataFilePath = writeDataFile(table, 20);
        commitDvFor(table, dataFilePath, List.of(1L, 3L, 5L, 7L, 9L));

        FileScanTask task = singleScanTask(table);
        long live = fileStats(table, task).rowCount();

        assertThat(live).isEqualTo(15L); // 20 - 5 deleted
        assertThat(task.deletes()).isNotEmpty();
    }

    @Test
    void liveRowCountUsesOnlyTheReferencedVectorInASharedPuffin() throws IOException {
        Table table = createV3Table("stats_shared_puffin");
        String small = writeDataFile(table, 4);
        String large = writeDataFile(table, 9);
        var factory = org.apache.iceberg.io.OutputFileFactory.builderFor(table, 0, 0)
                .format(org.apache.iceberg.FileFormat.PUFFIN).build();
        var writer = new org.apache.iceberg.deletes.BaseDVFileWriter(factory, ignored -> null);
        try (writer) {
            writer.delete(small, 0L, table.spec(), null);
            writer.delete(large, 1L, table.spec(), null);
            writer.delete(large, 2L, table.spec(), null);
        }
        var vectors = writer.result().deleteFiles();
        assertThat(vectors).hasSize(2);
        assertThat(vectors.get(0).location()).isEqualTo(vectors.get(1).location());
        assertThat(vectors.get(0).contentOffset()).isNotEqualTo(vectors.get(1).contentOffset());
        var delta = table.newRowDelta();
        vectors.forEach(delta::addDeletes);
        delta.commit();
        table.refresh();

        var counts = new java.util.HashMap<String, Long>();
        try (var tasks = table.newScan().planFiles()) {
            tasks.forEach(task -> counts.put(task.file().location(),
                    fileStats(table, task).rowCount()));
        }
        assertThat(counts).isEqualTo(Map.of(small, 3L, large, 7L));
    }

    @Test
    void physicalColumnBytesFollowFieldIdsAndSurvivePositionDeletes() throws IOException {
        Table table = createV3Table("physical_column_bytes");
        DataFile file = writeDataFileWithColumn(table, "name", "one", "two", "three");
        int id = table.schema().findField("name").fieldId();
        long nameBytes = file.columnSizes().get(id);
        assertThat(nameBytes).isPositive();
        // Retain only the name column's physical size while keeping both columns' pruning evidence.
        var metrics = new Metrics(file.recordCount(), Map.of(id, nameBytes), file.valueCounts(),
                file.nullValueCounts(), file.nanValueCounts(), file.lowerBounds(), file.upperBounds());
        table.newAppend().appendFile(DataFiles.builder(table.spec()).copy(file).withMetrics(metrics).build())
                .commit();
        assertThat(publicFileStats(table, file.location(), "id").totalSizeBytes()).isEqualTo(-1L);
        assertThat(publicFileStats(table, file.location(), "name").totalSizeBytes()).isEqualTo(nameBytes);

        commitDvFor(table, file.location(), List.of(0L));
        var retained = publicFileStats(table, file.location(), "name");
        assertThat(retained.rowCount()).isEqualTo(2L);
        assertThat(retained.totalSizeBytes()).isEqualTo(nameBytes);
    }

    @Test
    void absentNullMetricCannotProveAllRowsMatchAValue() throws IOException {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "score", Types.LongType.get()));
        Table table = catalog.createTable(TableIdentifier.of(NAMESPACE, "nullable_partial_metrics"),
                schema, PartitionSpec.unpartitioned(),
                Map.of("format-version", "3", "write.metadata.metrics.default", "full"));
        DataFile file = writeDataFileWithColumn(table, "score", 7L, null, 7L);
        int fieldId = table.schema().findField("score").fieldId();
        var available = new java.util.HashMap<>(file.nullValueCounts());
        assertThat(available.remove(fieldId)).isEqualTo(1L);
        // Iceberg metrics are optional per field. Keep the real bounds and omit just this count.
        var metrics = new Metrics(file.recordCount(), file.columnSizes(), file.valueCounts(), available,
                file.nanValueCounts(), file.lowerBounds(), file.upperBounds());
        table.newAppend().appendFile(DataFiles.builder(table.spec()).copy(file).withMetrics(metrics).build())
                .commit();
        var task = singleScanTask(table);
        assertThat(task.file().nullValueCounts()).doesNotContainKey(fieldId);
        var stats = publicFileStats(table, task.file().location(), "score");
        assertThat(stats.minValue()).isEqualTo(7L);
        assertThat(stats.maxValue()).isEqualTo(7L);
        assertThat(stats.rowCount()).isEqualTo(3L);
        assertThat(countLiveNulls(table, "score")).isOne();
        assertThat(stats.nullCount()).isEqualTo(-1L);
        assertThat(stats.allRowsSatisfy(ColumnComparisonOperator.EQUAL, 7L)).isFalse();
    }

    @Test
    void filesWithoutColumnEvidenceRetainOnlyTheFileLevelRowCount() throws IOException {
        Table table = createV3Table("no_metrics_evidence");
        table.updateProperties().set("write.metadata.metrics.default", "none").commit();
        DataFile file = writeDataFileWithColumn(table, "name", "same", null, "same");
        table.newAppend().appendFile(file).commit();
        var metadata = new IcebergMetadata(catalog, CATALOG_NAME);
        var files = metadata.getScopedIndexSupport(IcebergIndexTestSessions.scoped(CATALOG_NAME, NAMESPACE))
                .orElseThrow().getFileStatistics(CATALOG_NAME, NAMESPACE, "no_metrics_evidence",
                        Long.toString(table.currentSnapshot().snapshotId()), List.of(file.location()));
        assertThat(files).singleElement().satisfies(statistics -> {
            assertThat(statistics.rowCount()).isEqualTo(3L);
            assertThat(statistics.columnStatistics()).isEmpty();
        });
        assertThat(countLiveNulls(table, "name")).isOne();
    }

    @Test
    void deletionAdjustedNullCountIsExactOnlyWhenManifestProvesIt() throws IOException {
        Table allNull = createV3Table("all_null_with_dv");
        DataFile allNullFile = writeDataFileWithColumn(allNull, "name", null, null, null);
        allNull.newAppend().appendFile(allNullFile).commit();
        commitDvFor(allNull, allNullFile.location(), List.of(0L));
        var allNullStats = nameStats(allNull);
        assertThat(allNullStats.rowCount()).isEqualTo(2L);
        assertThat(countLiveNulls(allNull, "name")).isEqualTo(2L);
        assertThat(allNullStats.nullCount()).isEqualTo(2L);
        assertThat(publicFileStats(allNull, allNullFile.location(), "name")).isEqualTo(allNullStats);

        Table mixed = createV3Table("mixed_null_with_dv");
        DataFile mixedFile = writeDataFileWithColumn(mixed, "name", null, "same", "same");
        mixed.newAppend().appendFile(mixedFile).commit();
        commitDvFor(mixed, mixedFile.location(), List.of(0L));
        var mixedStats = nameStats(mixed);
        assertThat(mixedStats.rowCount()).isEqualTo(2L);
        assertThat(countLiveNulls(mixed, "name")).isZero();
        assertThat(mixedStats.nullCount()).isEqualTo(-1L);
        assertThat(publicFileStats(mixed, mixedFile.location(), "name")).isEqualTo(mixedStats);

        Table nonNull = createV3Table("non_null_with_dv");
        DataFile nonNullFile = writeDataFileWithColumn(nonNull, "name", "same", "same", "same");
        nonNull.newAppend().appendFile(nonNullFile).commit();
        commitDvFor(nonNull, nonNullFile.location(), List.of(0L));
        var nonNullStats = nameStats(nonNull);
        assertThat(nonNullStats.rowCount()).isEqualTo(2L);
        assertThat(nonNullStats.nullCount()).isZero();
        assertThat(nonNullStats.minValue()).isEqualTo("same");
        assertThat(publicFileStats(nonNull, nonNullFile.location(), "name")).isEqualTo(nonNullStats);
        assertThat(nonNullStats.allRowsSatisfy(ColumnComparisonOperator.EQUAL, "same")).isTrue();
    }

    @Test
    void readsOriginalFileStatisticsAndSchemaAfterTheHeadAdvances() {
        Table table = createV3Table("delayed_statistics");
        String originalFile = writeDataFile(table, 4);
        long originalSnapshot = table.currentSnapshot().snapshotId();
        writeDataFile(table, 9);
        table.updateSchema().renameColumn("name", "label").commit();
        table.refresh();
        assertThat(table.currentSnapshot().snapshotId()).isNotEqualTo(originalSnapshot);
        assertThat(table.schema().findField("label")).isNotNull();

        var metadata = new IcebergMetadata(catalog, CATALOG_NAME);
        var support = metadata.getScopedIndexSupport(IcebergIndexTestSessions.scoped(CATALOG_NAME, NAMESPACE))
                .orElseThrow();
        assertThatThrownBy(() -> support.getFileStatistics("another", NAMESPACE, "delayed_statistics",
                Long.toString(originalSnapshot), List.of(originalFile))).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> support.getFileStatistics(CATALOG_NAME, "another", "delayed_statistics",
                Long.toString(originalSnapshot), List.of(originalFile))).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> support.getFileStatistics(CATALOG_NAME, NAMESPACE, "delayed_statistics",
                null, List.of(originalFile))).isInstanceOf(NullPointerException.class);
        var statistics = support.getFileStatistics(CATALOG_NAME, NAMESPACE, "delayed_statistics",
                Long.toString(originalSnapshot), List.of(originalFile));
        assertThat(statistics).singleElement().satisfies(file -> {
            assertThat(file.dataFilePath()).isEqualTo(originalFile);
            assertThat(file.snapshotId()).isEqualTo(Long.toString(originalSnapshot));
            var originalName = findColumn(file.columnStatistics(), "name");
            assertThat(originalName).isNotNull();
            assertThat(originalName.rowCount()).isEqualTo(4);
        });
    }

    private static org.pangrova.connector.api.index.statistics.DataFileStatistics fileStats(
            Table table, FileScanTask task) {
        return IcebergFileStatistics.read(table, task, table.schema(), table.currentSnapshot().snapshotId());
    }

    private FileColumnStatistics nameStats(Table table) {
        return findColumn(fileStats(table, singleScanTask(table)).columnStatistics(), "name");
    }

    private FileColumnStatistics publicFileStats(Table table, String path, String column) {
        String tableName = table.name().substring(table.name().lastIndexOf('.') + 1);
        var metadata = new IcebergMetadata(catalog, CATALOG_NAME);
        var files = metadata.getScopedIndexSupport(IcebergIndexTestSessions.scoped(CATALOG_NAME, NAMESPACE))
                .orElseThrow().getFileStatistics(CATALOG_NAME, NAMESPACE, tableName,
                        Long.toString(table.currentSnapshot().snapshotId()), List.of(path));
        assertThat(files).hasSize(1);
        var stats = findColumn(files.get(0).columnStatistics(), column);
        assertThat(stats).isNotNull();
        return stats;
    }

    private static long countLiveNulls(Table table, String column) throws IOException {
        long count = 0;
        try (var rows = IcebergGenerics.read(table).build()) {
            for (var row : rows) {
                if (row.getField(column) == null) count++;
            }
        }
        return count;
    }

    private static DataFile writeDataFileWithColumn(Table table, String column, Object... values) throws IOException {
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).forTable(table)
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            for (int i = 0; i < values.length; i++) {
                var row = GenericRecord.create(table.schema());
                row.setField("id", (long) i);
                row.setField(column, values[i]);
                writer.write(row);
            }
        }
        return writer.toDataFile();
    }

    @Test
    void liveRowCount_neverNegative_evenIfAllRowsDeleted() {
        Table table = createV3Table("live_all_deleted");
        String dataFilePath = writeDataFile(table, 5);
        commitDvFor(table, dataFilePath, List.of(0L, 1L, 2L, 3L, 4L));

        FileScanTask task = singleScanTask(table);
        long live = fileStats(table, task).rowCount();

        assertThat(live).isEqualTo(0L);
    }

    @Test
    void liveRowCount_withEqualityDelete_returnsUnknownInsteadOfOverCount() {
        Table table = createTable("stats_eq_delete", "2");
        writeDataFile(table, 10);
        commitEqualityDeleteFor(table, List.of(2L, 4L));

        FileScanTask task = singleScanTask(table);

        assertThat(task.deletes()).isNotEmpty();
        assertThat(fileStats(table, task).rowCount())
                .isEqualTo(-1L);
    }

    @Test
    void buildFileColumnStatistics_withEqualityDelete_reportsUnknownRowCount() {
        Table table = createTable("stats_eq_delete_columns", "2");
        writeDataFile(table, 10);
        commitEqualityDeleteFor(table, List.of(2L));

        FileScanTask task = singleScanTask(table);

        List<FileColumnStatistics> stats = fileStats(table, task).columnStatistics();

        assertThat(stats).isNotEmpty();
        for (FileColumnStatistics cs : stats) {
            assertThat(cs.rowCount())
                    .isEqualTo(-1L);
        }
    }

    @Test
    void buildFileColumnStatistics_withoutPuffin_setsNdvToMinusOne() {
        Table table = createV3Table("stats_no_puffin");
        writeDataFile(table, 8);

        FileScanTask task = singleScanTask(table);

        List<FileColumnStatistics> stats = fileStats(table, task).columnStatistics();

        assertThat(stats).isNotEmpty();
        // No Puffin stats → NDV reported as -1 (unknown), distinct from 0.
        for (FileColumnStatistics cs : stats) {
            assertThat(cs.approximateNdv()).isEqualTo(-1L);
        }
    }

    @Test
    void twoFilesWithDifferentDistributionsDoNotInheritSnapshotNdv() throws IOException {
        Table table = createV3Table("file_scope_ndv");
        DataFile repeated = writeDataFileWithColumn(table, "name", "a", "a", "a");
        DataFile varied = writeDataFileWithColumn(table, "name", "b", "c");
        table.newAppend().appendFile(repeated).appendFile(varied).commit();
        var snapshot = table.currentSnapshot();
        // The metadata declaration is sufficient to test scoping; this is not a sketch decoder test.
        String type = org.apache.iceberg.puffin.StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1;
        var blob = new org.apache.iceberg.GenericBlobMetadata(type, snapshot.snapshotId(), snapshot.sequenceNumber(),
                List.of(table.schema().findField("name").fieldId()), Map.of("ndv", "3"));
        table.updateStatistics().setStatistics(new org.apache.iceberg.GenericStatisticsFile(snapshot.snapshotId(),
                table.location() + "/metadata/ndv.puffin", 128, 32, List.of(blob))).commit();
        table.refresh();
        assertThat(table.statisticsFiles()).singleElement().satisfies(statistics ->
                assertThat(statistics.blobMetadata().get(0).properties()).containsEntry("ndv", "3"));
        var first = publicFileStats(table, repeated.location(), "name");
        var second = publicFileStats(table, varied.location(), "name");
        assertThat(first.approximateNdv()).isEqualTo(-1L);
        assertThat(second.approximateNdv()).isEqualTo(-1L);
        assertThat(first.minValue()).isEqualTo("a");
        assertThat(second.maxValue()).isEqualTo("c");
    }

    @Test
    void aDeletionVectorAdjustsLiveRowsButDoesNotEstablishDistinctValues() {
        Table table = createV3Table("stats_dv_not_ndv");
        String path = writeDataFile(table, 20);
        commitDvFor(table, path, List.of(0L, 1L, 2L, 3L, 4L));
        var stats = publicFileStats(table, path, "id");
        assertThat(stats.rowCount()).isEqualTo(15L);
        assertThat(stats.approximateNdv()).isEqualTo(-1L);
    }

    @Test
    void buildFileColumnStatistics_dvAware_rowCountReflectsDeletes() {
        Table table = createV3Table("stats_row_count_after_dv");
        String dataFilePath = writeDataFile(table, 30);
        commitDvFor(table, dataFilePath, List.of(0L, 5L, 10L)); // 3 deletes, live=27

        FileScanTask task = singleScanTask(table);
        List<FileColumnStatistics> stats = fileStats(table, task).columnStatistics();

        assertThat(stats).isNotEmpty();
        for (FileColumnStatistics cs : stats) {
            assertThat(cs.rowCount()).isEqualTo(27L);
        }
    }

    private static FileColumnStatistics findColumn(List<FileColumnStatistics> stats, String name) {
        return stats.stream()
                .filter(s -> s.columnName().equals(name))
                .findFirst()
                .orElse(null);
    }

    private FileScanTask singleScanTask(Table table) {
        table.refresh();
        List<FileScanTask> tasks = new ArrayList<>();
        try (var iter = table.newScan().includeColumnStats().planFiles()) {
            iter.forEach(tasks::add);
        } catch (IOException e) {
            throw new UncheckedIOException("plan failed", e);
        }
        assertThat(tasks).hasSize(1);
        return tasks.get(0);
    }

    private void commitDvFor(Table table, String dataFilePath, List<Long> positions) {
        List<DeleteFile> deleteFiles = IcebergDeleteWriter.buildDeletionVectorFile(
                table, dataFilePath, positions);
        var rowDelta = table.newRowDelta();
        for (DeleteFile df : deleteFiles) {
            rowDelta.addDeletes(df);
        }
        rowDelta.commit();
        table.refresh();
    }

    private void commitEqualityDeleteFor(Table table, List<Long> ids) {
        Schema deleteSchema = new Schema(table.schema().findField("id"));
        List<Record> deleted = new ArrayList<>();
        for (long id : ids) {
            GenericRecord record = GenericRecord.create(deleteSchema);
            record.setField("id", id);
            deleted.add(record);
        }
        DeleteFile deleteFile = IcebergDeleteWriter.buildEqualityDeleteFile(
                table,
                new int[] {table.schema().findField("id").fieldId()},
                deleteSchema,
                deleted);
        table.newRowDelta().addDeletes(deleteFile).commit();
        table.refresh();
    }

    private Catalog buildHadoopCatalog() {
        Map<String, String> props = Map.of(
                "type", "hadoop",
                "warehouse", warehouse.toString());
        return org.apache.iceberg.CatalogUtil.buildIcebergCatalog(
                CATALOG_NAME, props, new org.apache.hadoop.conf.Configuration());
    }

    private Table createV3Table(String tableName) {
        return createTable(tableName, "3");
    }

    private Table createTable(String tableName, String formatVersion) {
        TableIdentifier tableId = TableIdentifier.of(NAMESPACE, tableName);
        return catalog.createTable(tableId, TEST_SCHEMA,
                PartitionSpec.unpartitioned(),
                Map.of("format-version", formatVersion,
                        "write.metadata.metrics.default", "full"));
    }

    private String writeDataFile(Table table, int rowCount) {
        String path = table.location() + "/data/" + UUID.randomUUID() + ".parquet";
        OutputFile outputFile = table.io().newOutputFile(path);
        try {
            DataWriter<Record> writer = Parquet.writeData(outputFile)
                    .schema(table.schema())
                    .createWriterFunc(GenericParquetWriter::create)
                    .overwrite()
                    .withSpec(PartitionSpec.unpartitioned())
                    .metricsConfig(org.apache.iceberg.MetricsConfig.forTable(table))
                    .build();
            for (int i = 0; i < rowCount; i++) {
                GenericRecord record = GenericRecord.create(table.schema());
                record.setField("id", (long) i);
                record.setField("name", "row_" + i);
                writer.write(record);
            }
            writer.close();
            table.newAppend().appendFile(writer.toDataFile()).commit();
            return path;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write data file", e);
        }
    }
}
