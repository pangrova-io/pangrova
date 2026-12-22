package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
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
import org.pangrova.connector.iceberg.index.IcebergSnapshotAwareMetadata;
import org.pangrova.connector.iceberg.write.IcebergDeleteWriter;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Index-derived row counts are only usable when the snapshot removes no rows from its data files. */
class IcebergSnapshotDeleteVisibilityTest {

    @TempDir
    Path directory;

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "region", Types.StringType.get()),
            Types.NestedField.optional(2, "score", Types.LongType.get()));

    @Test
    void snapshotWithoutDeleteFilesReportsNoDeletions() throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), directory.toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            Table table = catalog.createTable(TableIdentifier.of("db", "items"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            table.newAppend().appendFile(append(table, "only", "north", List.of(5L, 2L))).commit();

            var metadata = new IcebergSnapshotAwareMetadata(catalog, "db", "items");
            assertThat(metadata.snapshotAppliesDeletes(currentSnapshotId(table))).isFalse();
        }
    }

    @Test
    void snapshotWithPositionDeletesReportsDeletions() throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), directory.toUri().toString())) {
            catalog.createNamespace(Namespace.of("db"));
            Table table = catalog.createTable(TableIdentifier.of("db", "items"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            DataFile dataFile = append(table, "only", "north", List.of(5L, 2L));
            table.newAppend().appendFile(dataFile).commit();
            String beforeDeletes = currentSnapshotId(table);

            DeleteFile deleteFile = IcebergDeleteWriter.buildPositionDeleteFile(
                    table, dataFile.path().toString(), List.of(0L));
            table.newRowDelta().addDeletes(deleteFile).commit();

            var metadata = new IcebergSnapshotAwareMetadata(catalog, "db", "items");
            assertThat(metadata.snapshotAppliesDeletes(beforeDeletes)).isFalse();
            assertThat(metadata.snapshotAppliesDeletes(currentSnapshotId(table))).isTrue();
        }
    }

    private static String currentSnapshotId(Table table) {
        return Long.toString(table.currentSnapshot().snapshotId());
    }

    private static DataFile append(Table table, String name, String region, List<Long> scores)
            throws Exception {
        String path = table.location() + "/data/" + name + ".parquet";
        try (var out = Parquet.write(table.io().newOutputFile(path)).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create).build()) {
            for (Long score : scores) {
                GenericRecord row = GenericRecord.create(table.schema());
                row.setField("region", region);
                row.setField("score", score);
                out.add(row);
            }
        }
        return DataFiles.builder(table.spec()).withPath(path).withFormat("parquet")
                .withRecordCount(scores.size())
                .withFileSizeInBytes(table.io().newInputFile(path).getLength()).build();
    }
}
