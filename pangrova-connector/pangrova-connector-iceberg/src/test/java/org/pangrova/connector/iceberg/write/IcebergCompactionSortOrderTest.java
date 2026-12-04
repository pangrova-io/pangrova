package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.IcebergMaintenanceProcedures;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies actual physical Parquet row order for ordinary sorted COMPACT. */
class IcebergCompactionSortOrderTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "key", Types.StringType.get()));
    @TempDir Path warehouse;

    @Test
    void compactUsesTheOfficialTransformNullOrderAndSortMetadata() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("sort"));
            Path output = warehouse.resolve("sorted-data");
            var table = catalog.createTable(TableIdentifier.of("sort", "compact"),
                    SCHEMA, PartitionSpec.unpartitioned(), Map.of("format-version", "2",
                            TableProperties.WRITE_DATA_LOCATION, output.toString()));
            table.replaceSortOrder().asc(Expressions.truncate("key", 1), NullOrder.NULLS_FIRST)
                    .desc("id", NullOrder.NULLS_LAST).commit();
            append(table, 1, "aa");
            append(table, 2, "ab");
            append(table, 3, "ba");
            append(table, 4, "bb");
            append(table, 5, null);
            append(table, 6, "ac");
            long before = table.currentSnapshot().snapshotId();

            var summary = new IcebergMaintenanceProcedures(catalog)
                    .execute("compact", Map.of("arg0", "sort.compact")).get(0);
            table.refresh();
            assertThat(summary.getLong("files_compacted")).isEqualTo(6);
            assertThat(summary.getLong("files_produced")).isOne();
            assertThat(table.currentSnapshot().parentId()).isEqualTo(before);
            List<Long> order = new ArrayList<>();
            try (var tasks = table.newScan().planFiles()) {
                for (var task : tasks) {
                    var path = new org.apache.hadoop.fs.Path(task.file().location());
                    assertThat(Path.of(path.toUri().getPath()).getParent()).isEqualTo(output);
                    try (CloseableIterable<Record> rows = Parquet.read(table.io().newInputFile(task.file().location()))
                            .project(table.schema())
                            .createReaderFunc(fileSchema ->
                                    GenericParquetReaders.buildReader(table.schema(), fileSchema)).build()) {
                        rows.forEach(row -> order.add((Long) row.getField("id")));
                    }
                }
            }
            // Null first; 'a' and 'b' are transformed keys, with id descending inside each key.
            assertThat(order).containsExactly(5L, 6L, 2L, 1L, 4L, 3L);
            try (var tasks = table.newScan().planFiles()) {
                assertThat(tasks).singleElement().satisfies(task ->
                        assertThat(task.file().sortOrderId()).isEqualTo(table.sortOrder().orderId()));
            }
        }
    }

    @Test
    void comparatorUsesIcebergInternalTimestampForDayTransform() {
        var schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "event_time", Types.TimestampType.withoutZone()));
        var order = SortOrder.builderFor(schema).asc(Expressions.day("event_time"), NullOrder.NULLS_FIRST)
                .desc("id", NullOrder.NULLS_LAST).build();
        List<Record> rows = new ArrayList<>();
        rows.add(timestampRow(schema, 1, LocalDateTime.of(2025, 1, 2, 23, 59)));
        rows.add(timestampRow(schema, 3, LocalDateTime.of(2025, 1, 1, 17, 0)));
        rows.add(timestampRow(schema, 2, LocalDateTime.of(2025, 1, 1, 1, 0)));
        rows.add(timestampRow(schema, 4, null));

        IcebergCompactionExecutor.sortBySortOrder(rows, order, schema);
        assertThat(rows).extracting(row -> row.getField("id")).containsExactly(4L, 3L, 2L, 1L);
    }

    private static Record timestampRow(Schema schema, long id, LocalDateTime time) {
        var row = GenericRecord.create(schema);
        row.setField("id", id);
        row.setField("event_time", time);
        return row;
    }

    private static void append(Table table, long id, String key) throws IOException {
        var row = GenericRecord.create(table.schema());
        row.setField("id", id);
        row.setField("key", key);
        var writer = Parquet.writeData(table.io().newOutputFile(
                        table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .forTable(table).withSortOrder(org.apache.iceberg.SortOrder.unsorted())
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }
}
