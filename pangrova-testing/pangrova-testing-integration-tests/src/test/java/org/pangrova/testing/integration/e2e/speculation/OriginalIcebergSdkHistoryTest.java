package org.pangrova.testing.integration.e2e.speculation;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/** Tests the independent file views used by the remote fixtures, without contacting an object store. */
class OriginalIcebergSdkHistoryTest {
    @Test
    void publishedParquetRowsStayWithTheirOwnSnapshotAfterOverwrite(@TempDir Path local) throws Exception {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        var table = new HadoopTables(new Configuration()).create(schema, PartitionSpec.unpartitioned(),
                local.resolve("table").toUri().toString());
        var appended = write(table, "first", 7, 7, 9);
        table.newAppend().appendFile(appended).commit();
        try (var before = capture(table)) {
            var replacement = write(table, "second", 42);
            table.newOverwrite().deleteFile(appended).addFile(replacement).commit();
            try (var after = capture(table)) {
                assertNotEquals(before.snapshot(), after.snapshot());
                assertEquals(List.of(7L, 7L, 9L), before.rows());
                assertEquals(List.of(42L), after.rows());
                assertEquals(List.of(7L, 7L, 9L), before.rows());
            }
        }
    }

    private static DataFile write(Table table, String name, long... ids) throws IOException {
        var file = table.io().newOutputFile(table.location() + "/data/" + name + ".parquet");
        var writer = Parquet.writeData(file).forTable(table).createWriterFunc(GenericParquetWriter::create)
                .<Record>build();
        try (writer) {
            for (long id : ids) {
                var record = GenericRecord.create(table.schema());
                record.setField("id", id);
                writer.write(record);
            }
        }
        return writer.toDataFile();
    }

    private static Cut capture(Table table) throws IOException {
        var metadata = ((BaseTable) table).operations().current();
        var snapshot = metadata.currentSnapshot();
        var names = new LinkedHashSet<String>();
        names.add(metadata.metadataFileLocation());
        names.add(snapshot.manifestListLocation());
        snapshot.allManifests(table.io()).forEach(manifest -> names.add(manifest.path()));
        try (var tasks = table.newScan().useSnapshot(snapshot.snapshotId()).planFiles()) {
            for (var task : tasks) names.add(task.file().location());
        }
        var files = new OriginalIcebergSdkFiles();
        for (var name : names) {
            try (var input = table.io().newInputFile(name).newStream()) {
                files.add(name, input.readAllBytes());
            }
        }
        return new Cut(files, metadata.metadataFileLocation(), snapshot.snapshotId());
    }

    private record Cut(OriginalIcebergSdkFiles files, String metadata, long snapshot) implements AutoCloseable {
        List<Long> rows() throws IOException {
            var original = TableMetadataParser.read(files, metadata);
            assertEquals(snapshot, original.currentSnapshot().snapshotId());
            var selected = new BaseTable(new StaticTableOperations(original, files), "captured");
            var values = new ArrayList<Long>();
            try (var records = IcebergGenerics.read(selected).select("id").build()) {
                for (var row : records) values.add((Long) row.getField("id"));
            }
            return values.stream().sorted().toList();
        }

        @Override public void close() {
            files.close();
        }
    }
}
