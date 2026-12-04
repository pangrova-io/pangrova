package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopInputFile;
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

/** Real Iceberg partition-spec evolution with large and small whole Parquet files. */
class IcebergCompactionEvolutionTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "region", Types.StringType.get()),
            Types.NestedField.required(3, "payload", Types.StringType.get()));
    private static final int ROWS = 4_096;
    private static final long TARGET = 256 * 1024L;
    @TempDir Path warehouse;

    @Test
    void compactOldPartitionSpecRollsAtConfiguredSizeAndPreservesAllRows() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("evolution"));
            Path output = warehouse.resolve("compacted-data");
            var table = catalog.createTable(TableIdentifier.of("evolution", "compact"),
                    SCHEMA, PartitionSpec.builderFor(SCHEMA).identity("region").build(),
                    Map.of("format-version", "2",
                            TableProperties.WRITE_DATA_LOCATION, output.toString(),
                            TableProperties.PARQUET_COMPRESSION, "uncompressed",
                            TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "32768",
                            TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, Long.toString(TARGET)));
            int previousSpec = table.spec().specId();
            DataFile original = append(table, "old", 0, ROWS);
            assertThat(original.fileSizeInBytes()).isGreaterThan(8 * TARGET);

            table.updateSpec().removeField("region").commit();
            int currentSpec = table.spec().specId();
            assertThat(currentSpec).isNotEqualTo(previousSpec);
            append(table, "new", ROWS, 2);
            long before = table.currentSnapshot().snapshotId();

            var summary = IcebergCompactionExecutor.compact(table, TARGET);
            table.refresh();
            assertThat(summary.filesCompacted()).isEqualTo(2);
            assertThat(summary.filesProduced()).isGreaterThan(2);
            assertThat(table.currentSnapshot().parentId()).isEqualTo(before);
            List<DataFile> compacted = new ArrayList<>();
            try (var tasks = table.newScan().planFiles()) {
                for (var task : tasks) {
                    var file = new org.apache.hadoop.fs.Path(task.file().location());
                    var partition = task.spec().partitionToPath(task.file().partition());
                    assertThat(Path.of(file.toUri().getPath()).getParent()).isEqualTo(output.resolve(partition));
                    if (task.file().specId() == previousSpec) compacted.add(task.file());
                }
            }
            assertThat((long) compacted.size()).isEqualTo(summary.filesProduced() - 1);
            assertThat(compacted).hasSizeGreaterThan(1);
            assertThat(compacted.stream().mapToLong(DataFile::recordCount).sum()).isEqualTo(ROWS);
            for (DataFile file : compacted) {
                assertThat(file.partition().get(0, Object.class).toString()).isEqualTo("old");
                try (var reader = ParquetFileReader.open(HadoopInputFile.fromPath(
                        new org.apache.hadoop.fs.Path(file.location()), new Configuration()))) {
                    assertThat(reader.getFooter().getBlocks()).allSatisfy(block ->
                            assertThat(block.getColumns()).allSatisfy(column ->
                                    assertThat(column.getCodec()).isEqualTo(CompressionCodecName.UNCOMPRESSED)));
                }
            }
            boolean[] seen = new boolean[ROWS + 2];
            int count = 0;
            try (var rows = IcebergGenerics.read(table).build()) {
                for (var row : rows) {
                    int id = Math.toIntExact((Long) row.getField("id"));
                    assertThat(seen[id]).isFalse();
                    seen[id] = true;
                    String region = id < ROWS ? "old" : "new";
                    assertThat(row.getField("region").toString()).isEqualTo(region);
                    assertThat(row.getField("payload").toString()).isEqualTo(payload(id));
                    count++;
                }
            }
            assertThat(count).isEqualTo(ROWS + 2);
            try (var tasks = table.newScan().useSnapshot(before).planFiles()) {
                assertThat(tasks).hasSize(2);
            }
        }
    }

    @Test
    void admittedRunKeepsItsOriginalTableDataRoot() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("private_stage"));
            var table = catalog.createTable(TableIdentifier.of("private_stage", "compact"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2",
                            TableProperties.WRITE_DATA_LOCATION, warehouse.resolve("ordinary-data").toString()));
            for (int i = 0; i < 5; i++) append(table, "test", i, 1);
            var run = UUID.randomUUID();
            var result = IcebergCompactionExecutor.compact(table, run);
            assertThat(result.filesCompacted()).isEqualTo(5);
            assertThat(result.filesProduced()).isOne();
            table.refresh();
            assertThat(table.currentSnapshot().summary().get(IcebergCompactionExecutor.COMPACTION_RUN))
                    .isEqualTo(run.toString());
            try (var tasks = table.newScan().planFiles()) {
                assertThat(tasks).singleElement().satisfies(task -> {
                    var file = new org.apache.hadoop.fs.Path(task.file().location());
                    assertThat(file.getParent()).isEqualTo(new org.apache.hadoop.fs.Path(table.location(), "data"));
                });
            }
        }
    }

    private static String payload(int id) {
        return String.format(java.util.Locale.ROOT, "%08d", id).repeat(128);
    }

    private static DataFile append(Table table, String region, int first, int rows) throws IOException {
        var record = GenericRecord.create(table.schema());
        record.setField("id", (long) first);
        record.setField("region", region);
        record.setField("payload", payload(first));
        var partition = new PartitionKey(table.spec(), table.schema());
        partition.partition(record);
        var writer = Parquet.writeData(table.io().newOutputFile(
                        table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .forTable(table).withPartition(partition)
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            for (int i = first; i < first + rows; i++) {
                record.setField("id", (long) i);
                record.setField("payload", payload(i));
                writer.write(record);
            }
        }
        DataFile file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
        return file;
    }
}
