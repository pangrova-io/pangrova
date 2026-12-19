package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.IcebergMaintenanceProcedures;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Genuine pinned SDK ordinary COMPACT with shared equality and overlapping position deletes. */
class IcebergOrdinaryEqualityCompactionTest {
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    @TempDir Path warehouse;

    @Test
    void streamedCompactionPreservesOfficialEqualityAndPositionDeleteResult() throws IOException {
        exercise(false);
    }

    @Test
    void sortedCompactionPreservesOfficialEqualityAndPositionDeleteResult() throws IOException {
        exercise(true);
    }

    private void exercise(boolean sorted) throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            exerciseCatalog(catalog, sorted);
        }
    }

    /** The same ordinary connector procedure works with an independently persisted SDK catalog. */
    static <C extends Catalog & SupportsNamespaces> void exerciseCatalog(C catalog, boolean sorted)
            throws IOException {
        catalog.createNamespace(Namespace.of("compact"));
        Table table = catalog.createTable(TableIdentifier.of("compact", "items"), SCHEMA,
                PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
        var first = appendRows(table, 0, 1, 2, 3);
        appendRows(table, 2, 4, 5, 6);
        var equality = GenericRecord.create(SCHEMA);
        equality.setField("id", 2L);
        table.newRowDelta().addDeletes(IcebergDeleteWriter.buildEqualityDeleteFile(
                table, new int[]{1}, SCHEMA, List.of(equality))).commit();
        table.newRowDelta().addDeletes(IcebergDeleteWriter.buildPositionDeleteFile(
                table, first, List.of(1L, 2L))).commit();
        // The equality delete applies only to older data sequence numbers.
        appendRows(table, 2, 9);
        if (sorted) table.replaceSortOrder().desc("id").commit();
        table.refresh();
        long original = table.currentSnapshot().snapshotId();
        var expected = readSdk(table, original);
        assertThat(table.currentSnapshot().deleteManifests(table.io())).isNotEmpty();
        assertThat(IcebergCompactionExecutor.countSourceFiles(table, table.currentSnapshot())).isEqualTo(3);
        assertThat(expected).containsExactlyInAnyOrder(0L, 3L, 4L, 5L, 6L, 2L, 9L);
        try (var tasks = table.newScan().useSnapshot(original).planFiles()) {
            for (var task : tasks) {
                if (!task.file().location().equals(first)) continue;
                assertThat(task.deletes()).hasSize(2);
                var covered = IcebergCompactionDeleteCoverage.covered(table, table.currentSnapshot(),
                        Set.of(task.file()), new HashSet<>(task.deletes()));
                // A partial original-file cohort must leave the shared equality delete live.
                assertThat(covered).singleElement().satisfies(delete ->
                        assertThat(delete.content()).isEqualTo(FileContent.POSITION_DELETES));
            }
        }

        var result = new IcebergMaintenanceProcedures(catalog).execute("compact", Map.of("arg0", "compact.items"));
        assertThat(result).singleElement().satisfies(row -> {
            assertThat(row.getString("result")).isEqualTo("compact succeeded");
            assertThat(row.getLong("files_compacted")).isGreaterThanOrEqualTo(2);
            assertThat(row.getLong("delete_files_removed")).isEqualTo(2);
        });
        table.refresh();
        assertThat(table.currentSnapshot().parentId()).isEqualTo(original);
        assertThat(readSdk(table, table.currentSnapshot().snapshotId())).containsExactlyInAnyOrderElementsOf(
                expected);
        assertThat(readSdk(table, original)).containsExactlyInAnyOrderElementsOf(expected);

        assertThat(IcebergCompactionExecutor.countSourceFiles(table, table.snapshot(original))).isEqualTo(3);
        long physicalRows = 0;
        int physicalFiles = 0;
        try (var tasks = table.newScan().planFiles()) {
            for (var task : tasks) {
                assertThat(task.deletes()).isEmpty();
                physicalRows += task.file().recordCount();
                physicalFiles++;
            }
        }
        assertThat(physicalRows).isEqualTo(expected.size());
        assertThat(IcebergCompactionExecutor.countSourceFiles(table, table.currentSnapshot())).isEqualTo(physicalFiles);
    }

    private static String appendRows(Table table, long... values) throws IOException {
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).build();
        try (writer) {
            for (long id : values) {
                var row = GenericRecord.create(SCHEMA);
                row.setField("id", id);
                writer.write(row);
            }
        }
        var file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
        return file.location();
    }

    private static List<Long> readSdk(Table table, long snapshot) throws IOException {
        var rows = new ArrayList<Long>();
        try (var records = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var record : records) rows.add((Long) record.getField("id"));
        }
        return rows;
    }
}
