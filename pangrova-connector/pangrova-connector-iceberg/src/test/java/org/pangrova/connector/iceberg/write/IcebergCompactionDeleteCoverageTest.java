package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.HadoopTestGuard;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Exact ordinary SDK physical and logical row evidence for sorted local compaction. */
class IcebergCompactionDeleteCoverageTest {
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    @TempDir Path warehouse;

    @Test
    void sortedCompactionMaterializesTheUnionOfOrdinaryPositionDeletes() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("compact"));
            Table table = catalog.createTable(TableIdentifier.of("compact", "items"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            exercise(table);
        }
    }

    private static void exercise(Table table) throws IOException {
        String path = appendRows(table);
        table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(
                table, path, List.of(1L, 3L, 5L))).commit();
        table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(
                table, path, List.of(3L, 4L, 5L))).commit();
        table.replaceSortOrder().desc("id").commit();
        table.refresh();
        long original = table.currentSnapshot().snapshotId();

        List<Long> source = new ArrayList<>();
        try (var tasks = table.newScan().useSnapshot(original).planFiles()) {
            var task = tasks.iterator().next();
            assertThat(task.deletes()).hasSize(2);
            var effect = IcebergCompactionRows.readExactDeleteEffect(table, task,
                    row -> source.add((Long) row.getField("id")), () -> {});
            assertThat(effect).isEqualTo(new IcebergCompactionRows.Transfer(10, 6));
        }
        assertThat(source).containsExactly(0L, 2L, 6L, 7L, 8L, 9L);

        var result = IcebergCompactionExecutor.compact(table);
        assertThat(result.filesCompacted()).isOne();
        assertThat(result.filesProduced()).isOne();
        assertThat(result.deleteFilesRemoved()).isEqualTo(2);
        table.refresh();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(original);
        List<Long> output = new ArrayList<>();
        try (var tasks = table.newScan().planFiles()) {
            var task = tasks.iterator().next();
            assertThat(task.deletes()).isEmpty();
            assertThat(task.file().recordCount()).isEqualTo(6);
            assertThat(task.file().sortOrderId()).isEqualTo(table.sortOrder().orderId());
            IcebergCompactionRows.readExactDeleteEffect(table, task,
                    row -> output.add((Long) row.getField("id")), () -> {});
        }
        assertThat(output).containsExactly(9L, 8L, 7L, 6L, 2L, 0L);
        List<Long> historical = new ArrayList<>();
        try (var tasks = table.newScan().useSnapshot(original).planFiles()) {
            for (var task : tasks) {
                IcebergCompactionRows.readExactDeleteEffect(table, task,
                        row -> historical.add((Long) row.getField("id")), () -> {});
            }
        }
        assertThat(historical).isEqualTo(source);
    }

    private static String appendRows(Table table) throws IOException {
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).build();
        try (writer) {
            for (long id = 0; id < 10; id++) {
                var row = GenericRecord.create(SCHEMA);
                row.setField("id", id);
                writer.write(row);
            }
        }
        var file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
        return file.location();
    }
}
