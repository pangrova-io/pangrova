package org.pangrova.connector.iceberg.write;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionData;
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
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.iceberg.HadoopTestGuard;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Actual SDK scoped Parquet RECLUSTER rolls at the configured target and preserves rows and history. */
class IcebergReclusterTargetTest {
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "region", Types.StringType.get()),
            Types.NestedField.required(3, "payload", Types.StringType.get()));
    private static final TableIdentifier TABLE = TableIdentifier.of("clustering", "items");
    private static final long TARGET = 16_384L;

    @TempDir Path warehouse;

    @Test
    void configuredTargetRollsActualSortedScopedOutput() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            verify(catalog);
        }
    }

    static <C extends Catalog & SupportsNamespaces> void verify(C catalog) throws IOException {
        catalog.createNamespace(Namespace.of("clustering"));
        var table = catalog.createTable(TABLE, SCHEMA, PartitionSpec.builderFor(SCHEMA).identity("region").build(),
                Map.of("format-version", "2", TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, Long.toString(TARGET),
                        TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "8192"));
        append(table, "inside", 0, 400);
        append(table, "inside", 1, 400);
        String outside = append(table, "outside", 10_000, 2).location();
        table.replaceSortOrder().asc("id").commit();
        table.refresh();
        long original = table.currentSnapshot().snapshotId();
        var originalRows = readSnapshot(table, original);
        assertThat(originalRows).hasSize(802);
        assertThat(IcebergCompactionExecutor.configuredTarget(table)).isEqualTo(TARGET);

        UUID attempt = UUID.randomUUID();
        var scope = Expressions.equal("region", "inside");
        var checkpoints = new AtomicInteger();
        var staged = IcebergCompactionExecutor.stageRecluster(table, table.sortOrder(), attempt,
                rows -> IcebergCompactionExecutor.sortBySortOrder(rows, table.sortOrder(), SCHEMA),
                checkpoints::incrementAndGet, scope);
        assertThat(staged).hasSizeGreaterThan(1);
        assertThat(checkpoints.get()).isGreaterThan(staged.size());
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(original);
        verifySortedFiles(table, staged);

        assertThat(IcebergCompactionExecutor.publishRecluster(table, table.sortOrder(), UUID.randomUUID(),
                "configured-target", attempt, staged, scope)).isTrue();
        var reopened = catalog.loadTable(TABLE);
        reopened.refresh();
        assertThat(reopened.currentSnapshot().parentId()).isEqualTo(original);
        assertThat(readSnapshot(reopened, reopened.currentSnapshot().snapshotId()))
                .containsExactlyInAnyOrderElementsOf(originalRows);
        assertThat(readSnapshot(reopened, original)).containsExactlyInAnyOrderElementsOf(originalRows);
        var current = new ArrayList<String>();
        try (var tasks = reopened.newScan().planFiles()) {
            for (var task : tasks) current.add(task.file().location());
        }
        assertThat(current).hasSize(staged.size() + 1).contains(outside);
    }

    private static void verifySortedFiles(Table table, List<String> staged) throws IOException {
        var ids = new ArrayList<Long>();
        for (String fragment : staged) {
            var file = (DataFile) JsonUtil.parse(fragment, node -> ContentFileParser.fromJson(node, table.spec()));
            assertThat(file.sortOrderId()).isEqualTo(table.sortOrder().orderId());
            assertThat(file.partition().get(0, CharSequence.class).toString()).isEqualTo("inside");
            try (CloseableIterable<Record> reader = Parquet.read(table.io().newInputFile(file.location())).project(SCHEMA)
                    .createReaderFunc(type -> GenericParquetReaders.buildReader(SCHEMA, type)).build()) {
                int before = ids.size();
                for (Record row : reader) ids.add((Long) row.getField("id"));
                assertThat(ids.size() - before).isEqualTo((int) file.recordCount());
            }
        }
        assertThat(ids).containsExactlyElementsOf(
                java.util.stream.LongStream.range(0, 800).boxed().toList());
    }

    private static DataFile append(Table table, String region, long start, int count) throws IOException {
        var partition = new PartitionData(table.spec().partitionType());
        partition.set(0, region);
        var writer = Parquet.writeData(table.io().newOutputFile(
                table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .forTable(table).schema(SCHEMA).withSpec(table.spec()).withPartition(partition)
                .createWriterFunc(GenericParquetWriter::create).build();
        var random = new Random(start);
        byte[] contents = new byte[256];
        try (writer) {
            for (int i = count - 1; i >= 0; i--) {
                random.nextBytes(contents);
                var row = GenericRecord.create(SCHEMA);
                row.setField("id", start < 2 ? start + i * 2L : start + i);
                row.setField("region", region);
                row.setField("payload", HexFormat.of().formatHex(contents));
                writer.write(row);
            }
        }
        var file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
        return file;
    }

    private static List<String> readSnapshot(Table table, long snapshot) throws IOException {
        var rows = new ArrayList<String>();
        try (var reader = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (Record row : reader) {
                rows.add(row.getField("region") + ":" + row.getField("id") + ":" + row.getField("payload"));
            }
        }
        return rows;
    }
}
