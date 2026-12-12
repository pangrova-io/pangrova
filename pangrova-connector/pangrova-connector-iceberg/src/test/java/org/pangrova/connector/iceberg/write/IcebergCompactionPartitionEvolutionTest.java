package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeWrapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.IcebergMaintenanceProcedures;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary unsorted bin packing obeys the official SDK planner's selected current partition spec. */
class IcebergCompactionPartitionEvolutionTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "region", Types.StringType.get()),
            Types.NestedField.required(3, "event_ts", Types.TimestampType.withoutZone()));
    private static final TableIdentifier TABLE = TableIdentifier.of("compact", "evolved");

    @TempDir Path warehouse;

    @Test
    void oldUnpartitionedFilesAreRewrittenIntoCurrentTypedTransform() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            verify(catalog, 2);
        }
    }

    @Test
    void ordinaryPartitionEvictionPreservesAllCurrentSpecRows() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            verify(catalog, 12);
        }
    }

    static <C extends Catalog & SupportsNamespaces> void verify(C catalog, int partitions) throws IOException {
        catalog.createNamespace(Namespace.of("compact"));
        var table = catalog.createTable(TABLE, SCHEMA, PartitionSpec.unpartitioned(),
                Map.of("format-version", "2", TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, "1048576"));
        int sourceSpec = table.spec().specId();
        for (int file = 0; file < 5; file++) append(table, file, partitions);
        table.updateSpec().addField("region").addField(
                org.apache.iceberg.expressions.Expressions.day("event_ts")).commit();
        table.refresh();
        int currentSpec = table.spec().specId();
        assertThat(currentSpec).isNotEqualTo(sourceSpec);
        long original = table.currentSnapshot().snapshotId();
        var expected = snapshotRows(table, original);
        assertThat(IcebergCompactionExecutor.countSourceFiles(table, table.currentSnapshot())).isEqualTo(5);
        assertThat(expected).hasSize(5 * partitions);

        var result = new IcebergMaintenanceProcedures(catalog)
                .execute("compact", Map.of("arg0", "compact.evolved")).get(0);
        assertThat(result.getLong("files_compacted")).isEqualTo(5L);
        var reopened = catalog.loadTable(TABLE);
        reopened.refresh();
        assertThat(reopened.currentSnapshot().parentId()).isEqualTo(original);
        assertThat(snapshotRows(reopened, original)).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(snapshotRows(reopened, reopened.currentSnapshot().snapshotId()))
                .containsExactlyInAnyOrderElementsOf(expected);
        verifyCurrentFiles(reopened, currentSpec, partitions, result.getLong("files_produced"));
        assertThat(IcebergCompactionExecutor.countSourceFiles(reopened, reopened.snapshot(original))).isEqualTo(5);
        assertThat((long) IcebergCompactionExecutor.countSourceFiles(reopened, reopened.currentSnapshot()))
                .isEqualTo(result.getLong("files_produced"));
        try (var tasks = reopened.newScan().useSnapshot(original).planFiles()) {
            assertThat(tasks).hasSize(5).allSatisfy(task -> assertThat(task.spec().specId()).isEqualTo(sourceSpec));
        }
    }

    private static void verifyCurrentFiles(Table table, int currentSpec, int partitions, long outputFiles)
            throws IOException {
        var key = new PartitionKey(table.spec(), table.schema());
        var wrapper = new InternalRecordWrapper(table.schema().asStruct());
        var layout = StructLikeWrapper.forType(table.spec().partitionType());
        var observed = new HashSet<String>();
        int count = 0;
        long rows = 0;
        try (var tasks = table.newScan().planFiles()) {
            for (var task : tasks) {
                count++;
                assertThat(task.spec().specId()).isEqualTo(currentSpec);
                assertThat(task.file().specId()).isEqualTo(currentSpec);
                var expected = layout.copyFor(task.file().partition());
                long fileRows = 0;
                try (CloseableIterable<Record> reader = Parquet.read(table.io().newInputFile(task.file().location()))
                        .project(SCHEMA).createReaderFunc(type -> GenericParquetReaders.buildReader(SCHEMA, type))
                        .build()) {
                    for (Record row : reader) {
                        key.partition(wrapper.wrap(row));
                        assertThat(layout.set(key)).isEqualTo(expected);
                        observed.add(row.getField("region").toString());
                        fileRows++;
                    }
                }
                assertThat(fileRows).isEqualTo(task.file().recordCount());
                rows += fileRows;
            }
        }
        assertThat(count).isEqualTo(outputFiles);
        assertThat(observed).hasSize(partitions);
        assertThat(rows).isEqualTo(5L * partitions);
        if (partitions == 2) assertThat(count).isEqualTo(2);
    }

    private static void append(Table table, int file, int partitions) throws IOException {
        var writer = Parquet.writeData(table.io().newOutputFile(
                table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .forTable(table).schema(SCHEMA).withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            for (int partition = 0; partition < partitions; partition++) {
                var row = GenericRecord.create(SCHEMA);
                row.setField("id", (long) file * partitions + partition);
                row.setField("region", "region-" + partition);
                row.setField("event_ts", LocalDateTime.of(2026, 1, partition + 1, 12, 30));
                writer.write(row);
            }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static List<String> snapshotRows(Table table, long snapshot) throws IOException {
        var rows = new ArrayList<String>();
        try (var reader = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (Record row : reader) {
                rows.add(row.getField("id") + ":" + row.getField("region") + ":" + row.getField("event_ts"));
            }
        }
        return rows;
    }
}
