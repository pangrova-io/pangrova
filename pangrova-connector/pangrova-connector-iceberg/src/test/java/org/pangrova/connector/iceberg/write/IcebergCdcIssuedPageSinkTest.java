package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ContentFileParser;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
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
import org.pangrova.connector.api.enums.CdcRowKind;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.enums.IcebergOverwriteScope;
import org.pangrova.connector.iceberg.handle.IcebergDeclarationProperties;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.types.value.TypedRow;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Original normal CDC matching and deterministic output writers; no external service or public role. */
class IcebergCdcIssuedPageSinkTest {
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    @TempDir Path warehouse;

    @Test
    void originalOrderedUpdatesAndDeletesOnlyStageTwoAllocatedObjects() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("cdc"));
            var table = catalog.createTable(TableIdentifier.of("cdc", "items"), SCHEMA,
                    PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var first = data(table, "first", 1L, 2L, 3L);
            var second = data(table, "second", 4L, 5L, 6L);
            table.newAppend().appendFile(first).appendFile(second).commit();
            table.refresh();
            var original = ((HasTableOperations) table).operations().current();
            long base = original.currentSnapshot().snapshotId();
            var output = new IcebergOutputTableHandle("cdc", "items", original.uuid(), original.location(),
                    SchemaParser.toJson(original.schema()), PartitionSpecParser.toJson(original.spec()),
                    2, base, "MERGE", IcebergOverwriteScope.NONE, Map.of(),
                    IcebergDeclarationProperties.capture(original.properties()));
            String dataUri = table.location() + "/data/issued-data.parquet";
            String deletesUri = table.location() + "/data/issued-deletes.parquet";
            byte[] fragment;
            try (var sink = new IcebergCdcPageSink(table, output,
                    new IcebergCdcPageSink.IssuedOutputs(dataUri, deletesUri, () -> {}))) {
                sink.appendRow(row(2), CdcRowKind.UPDATE_BEFORE);
                sink.appendRow(row(20), CdcRowKind.UPDATE_AFTER);
                sink.appendRow(row(4), CdcRowKind.DELETE);
                sink.appendRow(row(40), CdcRowKind.INSERT);
                sink.appendRow(row(6), CdcRowKind.UPDATE_BEFORE);
                sink.appendRow(row(60), CdcRowKind.UPDATE_AFTER);
                fragment = sink.finishWithMetadata();
            }
            var files = new ObjectMapper().readTree(fragment);
            assertThat(files.get("operation").asText()).isEqualTo("CDC_MERGE");
            assertThat(files.get("dataFiles")).hasSize(1);
            assertThat(files.get("deleteFiles")).hasSize(1);
            var appended = (DataFile) ContentFileParser.fromJson(files.get("dataFiles").get(0), table.spec());
            var deleted = (DeleteFile) ContentFileParser.fromJson(files.get("deleteFiles").get(0), table.spec());
            assertThat(appended.location()).isEqualTo(dataUri);
            assertThat(deleted.location()).isEqualTo(deletesUri);
            assertThat(deleted.recordCount()).isEqualTo(3);
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(base);
            table.newRowDelta().validateFromSnapshot(base)
                    .validateDataFilesExist(List.of(first.location(), second.location()))
                    .validateDeletedFiles().validateNoConflictingDataFiles().validateNoConflictingDeleteFiles()
                    .addRows(appended).addDeletes(deleted).commit();
            table.refresh();
            assertThat(values(table, base)).containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L, 6L);
            assertThat(values(table, table.currentSnapshot().snapshotId()))
                    .containsExactlyInAnyOrder(1L, 3L, 5L, 20L, 40L, 60L);

            var current = ((HasTableOperations) table).operations().current();
            var emptyOut = new IcebergOutputTableHandle("cdc", "items", current.uuid(), current.location(),
                    SchemaParser.toJson(current.schema()), PartitionSpecParser.toJson(current.spec()), 2,
                    current.currentSnapshot().snapshotId(), "MERGE", IcebergOverwriteScope.NONE, Map.of(),
                    IcebergDeclarationProperties.capture(current.properties()));
            String emptyData = table.location() + "/data/empty-data.parquet";
            String emptyDeletes = table.location() + "/data/empty-deletes.parquet";
            try (var empty = new IcebergCdcPageSink(table, emptyOut,
                    new IcebergCdcPageSink.IssuedOutputs(emptyData, emptyDeletes, () -> {}))) {
                byte[] result = empty.finishWithMetadata();
                var none = new ObjectMapper().readTree(result);
                assertThat(none.get("operation").asText()).isEqualTo("CDC_MERGE");
                assertThat(none.get("dataFiles")).isEmpty();
                assertThat(none.get("deleteFiles")).isEmpty();
                assertThat(table.io().newInputFile(emptyData).exists()).isFalse();
                assertThat(table.io().newInputFile(emptyDeletes).exists()).isFalse();
            }
        }
    }

    private static TypedRow row(long id) { return TypedRow.builder().putLong("id", id).build(); }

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
