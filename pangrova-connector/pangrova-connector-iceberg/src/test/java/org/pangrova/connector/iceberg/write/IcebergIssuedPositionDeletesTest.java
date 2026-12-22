package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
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

import static org.assertj.core.api.Assertions.assertThat;

/** Real official v2 RowDelta with one original combined position-delete file and immutable historic snapshots. */
class IcebergIssuedPositionDeletesTest {
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    @TempDir Path warehouse;

    @Test
    void originalTwoSourceFilesShareOneOfficialPositionDeleteAndKeepHistory() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("cdc"));
            var table = catalog.createTable(TableIdentifier.of("cdc", "items"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var first = data(table, "first", 1L, 2L, 3L);
            var second = data(table, "second", 4L, 5L, 6L);
            table.newAppend().appendFile(first).appendFile(second).commit();
            table.refresh();
            long base = table.currentSnapshot().snapshotId();
            String allocated = table.location() + "/data/original-cdc-position-deletes.parquet";
            var delete = IcebergIssuedPositionDeletes.write(table, base, allocated, List.of(
                    new IcebergIssuedPositionDeletes.Removal(second, List.of(0L, 2L)),
                    new IcebergIssuedPositionDeletes.Removal(first, List.of(1L))), 20_000);
            assertThat(delete.location()).isEqualTo(allocated);
            assertThat(delete.recordCount()).isEqualTo(3);
            var inserted = data(table, "original-cdc-data", 20L, 40L, 60L);
            table.newRowDelta().validateFromSnapshot(base)
                    .validateDataFilesExist(List.of(first.location(), second.location()))
                    .validateDeletedFiles().validateNoConflictingDataFiles().validateNoConflictingDeleteFiles()
                    .addRows(inserted).addDeletes(delete).commit();
            table.refresh();
            long current = table.currentSnapshot().snapshotId();
            assertThat(values(table, base)).containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L, 6L);
            assertThat(values(table, current)).containsExactlyInAnyOrder(1L, 3L, 5L, 20L, 40L, 60L);
            try (var tasks = table.newScan().useSnapshot(current).planFiles()) {
                assertThat(tasks).filteredOn(task -> task.file().location().equals(first.location())
                        || task.file().location().equals(second.location())).hasSize(2)
                        .allSatisfy(task -> assertThat(task.deletes()).extracting(file -> file.location())
                                .containsExactly(allocated));
            }
        }
    }

    private static DataFile data(Table table, String name, Long... values) throws IOException {
        var output = table.io().newOutputFile(table.location() + "/data/" + name + ".parquet");
        var writer = Parquet.writeData(output).schema(SCHEMA).withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            for (long value : values) {
                var row = GenericRecord.create(SCHEMA);
                row.setField("id", value);
                writer.write(row);
            }
        }
        return writer.toDataFile();
    }

    private static List<Long> values(Table table, long snapshot) throws IOException {
        var result = new ArrayList<Long>();
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (Record row : rows) result.add((Long) row.getField("id"));
        }
        return List.copyOf(result);
    }
}
