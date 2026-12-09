package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.orc.GenericOrcWriter;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.orc.ORC;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.IcebergMaintenanceProcedures;
import org.pangrova.connector.iceberg.read.IcebergDataFileReader;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Real ordinary SDK whole-file compaction with mixed physical input and explicit output policy. */
class IcebergOrdinaryOrcCompactionTest {
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    @TempDir Path warehouse;

    @ParameterizedTest
    @CsvSource({"ORC,false", "ORC,true", "PARQUET,false"})
    void compactsOfficialOrcAndParquetFilesToTheTableOutputPolicy(FileFormat outputFormat, boolean sorted)
            throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("compact"));
            var table = catalog.createTable(TableIdentifier.of("compact", "mixed"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2",
                            TableProperties.DEFAULT_FILE_FORMAT, outputFormat.name().toLowerCase(Locale.ROOT)));
            var orc = append(table, FileFormat.ORC, 0);
            append(table, FileFormat.PARQUET, 4);
            table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(
                    table, orc.location(), List.of(1L))).commit();
            if (sorted) table.replaceSortOrder().desc("id").commit();
            table.refresh();
            exercise(catalog, table, outputFormat, sorted);
        }
    }

    private static void exercise(HadoopCatalog catalog, Table table, FileFormat outputFormat, boolean sorted)
            throws IOException {
        long original = table.currentSnapshot().snapshotId();
        var expected = List.of(0L, 2L, 3L, 4L, 5L, 6L, 7L);
        assertThat(rows(table, original)).containsExactlyInAnyOrderElementsOf(expected);
        var summary = new IcebergMaintenanceProcedures(catalog)
                .execute("compact", Map.of("arg0", "compact.mixed")).get(0);
        table.refresh();
        assertThat(summary.getLong("files_compacted")).isEqualTo(2L);
        assertThat(summary.getLong("files_produced")).isOne();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(original);
        assertThat(rows(table, table.currentSnapshot().snapshotId())).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(rows(table, original)).containsExactlyInAnyOrderElementsOf(expected);
        try (var tasks = table.newScan().planFiles()) {
            var task = tasks.iterator().next();
            var file = task.file();
            assertThat(task.deletes()).isEmpty();
            assertThat(file.format()).isEqualTo(outputFormat);
            assertThat(file.location()).endsWith(outputFormat.addExtension(""));
            assertThat(file.recordCount()).isEqualTo(expected.size());
            var input = table.io().newInputFile(file.location());
            assertThat(input.getLength()).isEqualTo(file.fileSizeInBytes());
            if (sorted) {
                assertThat(file.sortOrderId()).isEqualTo(table.sortOrder().orderId());
                try (var records = IcebergDataFileReader.openProjected(input, file.format(), SCHEMA,
                        0, file.fileSizeInBytes())) {
                    assertThat(records).extracting(row -> row.getField("id"))
                            .containsExactly(7L, 6L, 5L, 4L, 3L, 2L, 0L);
                }
            }
        }
    }

    private static DataFile append(Table table, FileFormat format, long first) throws IOException {
        var output = table.io().newOutputFile(table.location() + "/data/"
                + format.addExtension(UUID.randomUUID().toString()));
        DataWriter<Record> writer = switch (format) {
            case ORC -> ORC.writeData(output).forTable(table).schema(SCHEMA).withSpec(table.spec())
                    .createWriterFunc(GenericOrcWriter::buildWriter).build();
            case PARQUET -> Parquet.writeData(output).forTable(table).schema(SCHEMA).withSpec(table.spec())
                    .createWriterFunc(GenericParquetWriter::create).build();
            default -> throw new IllegalArgumentException("Unsupported fixture format");
        };
        try (writer) {
            for (long id = first; id < first + 4; id++) {
                var row = GenericRecord.create(SCHEMA);
                row.setField("id", id);
                writer.write(row);
            }
        }
        var file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
        return file;
    }

    private static List<Long> rows(Table table, long snapshot) throws IOException {
        var ids = new ArrayList<Long>();
        try (var records = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            records.forEach(row -> ids.add((Long) row.getField("id")));
        }
        return ids;
    }
}
