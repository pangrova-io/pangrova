package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.read.IcebergDataFileReader;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary registered Parquet identity partitions and their maintenance read paths. */
class IcebergReclusterIdentityPartitionTest {
    private static final Schema PHYSICAL = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    private static final Schema TABLE_SCHEMA = new Schema(PHYSICAL.columns().get(0),
            Types.NestedField.required(2, "region", Types.StringType.get()));

    @TempDir Path directory;

    @Test
    void scopedReclusterMaterializesManifestIdentityAndPreservesPhysicalOrderAndHistory() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), directory.toString())) {
            catalog.createNamespace(Namespace.of("maintenance"));
            var table = catalog.createTable(TableIdentifier.of("maintenance", "registered"), TABLE_SCHEMA,
                    PartitionSpec.builderFor(TABLE_SCHEMA).identity("region").build(), Map.of("format-version", "2"));
            var right = append(table, "华西", 9L, 8L);
            append(table, "华东", 1L, 4L);
            append(table, "华东", 2L, 3L);
            table.replaceSortOrder().desc("id").commit();
            table.refresh();
            long parent = table.currentSnapshot().snapshotId();
            var expected = logicalRows(table, parent);
            assertThat(expected).containsExactlyInAnyOrder("1:华东", "2:华东", "3:华东", "4:华东", "8:华西", "9:华西");
            var scope = Expressions.equal("region", "华东");
            var attempt = UUID.randomUUID();
            var order = table.sortOrder();
            var fragments = IcebergCompactionExecutor.stageRecluster(table, order, attempt, rows -> {
                assertThat(rows).extracting(row -> row.getField("region"))
                        .containsExactly("华东", "华东", "华东", "华东");
                IcebergCompactionExecutor.sortBySortOrder(rows, order, table.schema());
            }, () -> {}, scope);
            assertThat(fragments).hasSize(1);
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(parent);
            assertThat(IcebergCompactionExecutor.publishRecluster(table, order, UUID.randomUUID(),
                    "registered-identity-fixture", attempt, fragments, scope)).isTrue();
            table.refresh();
            assertThat(table.currentSnapshot().parentId()).isEqualTo(parent);
            assertThat(logicalRows(table, parent)).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(logicalRows(table, table.currentSnapshot().snapshotId()))
                    .containsExactlyInAnyOrderElementsOf(expected);
            verifyPhysical(table, right);
        }
    }

    @Test
    void logicalReaderReconstructsRegisteredPartitionValuesAcrossSelectedSnapshots() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), directory.toString())) {
            catalog.createNamespace(Namespace.of("maintenance"));
            var id = TableIdentifier.of("maintenance", "logical_registered");
            var table = catalog.createTable(id, TABLE_SCHEMA,
                    PartitionSpec.builderFor(TABLE_SCHEMA).identity("region").build(), Map.of("format-version", "2"));
            var east = append(table, "华东", 1L, 4L);
            append(table, "华西", 9L, 8L);
            long first = table.currentSnapshot().snapshotId();
            append(table, "华东", 2L, 3L);
            long second = table.currentSnapshot().snapshotId();
            table.newRowDelta().addDeletes(
                    IcebergDeleteWriter.buildPositionDeleteFile(table, east, List.of(1L))).commit();
            long third = table.currentSnapshot().snapshotId();
            try (var independent = new HadoopCatalog(new Configuration(), directory.toString())) {
                Table observed = independent.loadTable(id);
                assertLogicalReader(observed, first, List.of("1:华东", "4:华东", "9:华西", "8:华西"));
                assertLogicalReader(observed, second,
                        List.of("1:华东", "4:华东", "9:华西", "8:华西", "2:华东", "3:华东"));
                assertLogicalReader(observed, third, List.of("1:华东", "9:华西", "8:华西", "2:华东", "3:华东"));
            }
        }
    }

    private static void assertLogicalReader(Table table, long snapshot, List<String> expected) throws IOException {
        var rows = new ArrayList<String>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : tasks) {
                IcebergLogicalParquetReader.forEachWholeFile(table, task,
                        row -> rows.add(row.getField("id") + ":" + row.getField("region")));
            }
        }
        assertThat(rows).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(rows).containsExactlyInAnyOrderElementsOf(logicalRows(table, snapshot));
    }

    private static void verifyPhysical(Table table, DataFile untouched) throws IOException {
        try (var tasks = table.newScan().filter(Expressions.equal("region", "华西")).planFiles()) {
            assertThat(tasks).singleElement().satisfies(task ->
                    assertThat(task.file().location()).isEqualTo(untouched.location()));
        }
        try (var tasks = table.newScan().filter(Expressions.equal("region", "华东")).planFiles()) {
            assertThat(tasks).hasSize(1);
            var file = tasks.iterator().next().file();
            assertThat(file.sortOrderId()).isEqualTo(table.sortOrder().orderId());
            var input = table.io().newInputFile(file.location());
            // Ordinary physical reader has NO partition constant override: the rewritten file must contain it.
            try (var rows = IcebergDataFileReader.openProjected(input, file.format(), TABLE_SCHEMA,
                    0, file.fileSizeInBytes())) {
                var values = new ArrayList<String>();
                rows.forEach(row -> values.add(row.getField("id") + ":" + row.getField("region")));
                assertThat(values).containsExactly("4:华东", "3:华东", "2:华东", "1:华东");
            }
        }
    }

    private static DataFile append(Table table, String region, long... ids) throws IOException {
        var partition = new PartitionData(table.spec().partitionType());
        partition.set(0, region);
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(PHYSICAL).withSpec(table.spec()).withPartition(partition)
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            for (long id : ids) {
                var row = GenericRecord.create(PHYSICAL);
                row.setField("id", id);
                writer.write(row);
            }
        }
        var file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
        return file;
    }

    private static List<String> logicalRows(Table table, long snapshot) throws IOException {
        var result = new ArrayList<String>();
        try (var records = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            records.forEach(row -> result.add(row.getField("id") + ":" + row.getField("region")));
        }
        return result;
    }
}
