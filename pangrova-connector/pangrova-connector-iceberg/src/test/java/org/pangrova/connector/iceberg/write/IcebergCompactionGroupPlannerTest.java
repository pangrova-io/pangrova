package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.BaseFileScanTask;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.hadoop.conf.Configuration;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

class IcebergCompactionGroupPlannerTest {
    private static final Schema TEST_SCHEMA = new Schema(
            Types.NestedField.optional(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));
    private static final String NAMESPACE = "planner";
    @TempDir Path warehouse;
    private HadoopCatalog catalog;

    @BeforeEach
    void createCatalog() {
        HadoopTestGuard.assumeHadoopCompatible();
        catalog = new HadoopCatalog(new Configuration(), warehouse.toString());
        catalog.createNamespace(Namespace.of(NAMESPACE));
    }

    @AfterEach
    void closeCatalog() throws IOException {
        if (catalog != null) catalog.close();
    }

    @Test
    void boundedSdkPlannerProducesExecutableGroupsWithoutAccumulatingTheTable() throws IOException {
        Table table = createV3Table("bounded_groups");
        for (int file = 0; file < 8; file++) {
            writeFile(table, "shared", 4);
        }
        long snapshot = table.currentSnapshot().snapshotId();
        var limits = new IcebergCompactionDataStage.Limits(3, 8L * 1024 * 1024, 4,
                8L * 1024 * 1024, 2L * 1024 * 1024);
        var window = new IcebergCompactionGroupPlanner.Window(1, 3, 8L * 1024 * 1024);
        Set<String> original = new HashSet<>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            tasks.forEach(task -> original.add(task.file().location()));
        }
        Set<String> seen = new HashSet<>();
        Set<DataFile> inputFiles = new HashSet<>();
        Set<DataFile> outputFiles = new HashSet<>();
        var result = IcebergCompactionGroupPlanner.plan(table, snapshot, limits, window, group -> {
            assertThat(group.inputFiles()).isBetween(2, 3);
            var tasks = IcebergCompactionGroupCodec.decode(table, snapshot, group.metadata().bytes(),
                    group.metadata().sha256(), limits);
            assertThat(tasks).hasSize(group.inputFiles());
            tasks.forEach(task -> {
                assertThat(seen.add(task.file().location())).isTrue();
                inputFiles.add(task.file());
            });
            long bytes = tasks.stream().mapToLong(task -> task.file().fileSizeInBytes()).sum();
            assertThat(group.inputBytes()).isEqualTo(bytes);
            try (var stage = new IcebergCompactionDataStage(table, snapshot, tasks, UUID.randomUUID(),
                    limits, () -> {})) {
                var rewritten = stage.execute(() -> {});
                assertThat(rewritten.inputRows()).isEqualTo(group.inputRows());
                outputFiles.addAll(rewritten.files());
            }
        });
        assertThat(result.scannedFiles()).isEqualTo(8);
        assertThat(result.selectedFiles()).isEqualTo(8);
        assertThat(result.eligibleButDeferredFiles()).isZero();
        assertThat(result.otherFiles()).isZero();
        assertThat(result.groups()).isEqualTo(3);
        assertThat(result.peakPartitions()).isOne();
        assertThat(result.peakFiles()).isEqualTo(3);
        assertThat(result.peakMetadataBytes()).isLessThanOrEqualTo(window.metadataBytes());
        assertThat(seen).isEqualTo(original);
        assertThat(outputFiles).hasSize(3);
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
        table.newRewrite().validateFromSnapshot(snapshot).dataSequenceNumber(table.currentSnapshot().sequenceNumber())
                .rewriteFiles(inputFiles, outputFiles).commit();
        try (var rows = IcebergGenerics.read(table).build()) {
            assertThat(rows).hasSize(32);
        }
        try (var originalTasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            assertThat(originalTasks).hasSize(8);
        }
        try (var resultTasks = table.newScan().planFiles()) {
            assertThat(resultTasks).hasSize(3);
        }
    }

    @Test
    void boundedPartitionWindowAccountsForDeferredSingletonsOnEviction() throws IOException {
        var table = catalog.createTable(TableIdentifier.of(NAMESPACE, "bounded_eviction"), TEST_SCHEMA,
                PartitionSpec.builderFor(TEST_SCHEMA).identity("name").build(), Map.of("format-version", "2"));
        for (String name : List.of("A", "B", "C")) {
            writeFile(table, name, 1);
            writeFile(table, name, 1);
        }
        long snapshot = table.currentSnapshot().snapshotId();
        var partitions = new java.util.HashMap<String, List<FileScanTask>>();
        try (var files = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : files) {
                String partition = task.file().partition().get(0, Object.class).toString();
                partitions.computeIfAbsent(partition, ignored -> new ArrayList<>()).add(task);
            }
        }
        var order = List.of(partitions.get("A").get(0), partitions.get("B").get(0), partitions.get("A").get(1),
                partitions.get("C").get(0), partitions.get("B").get(1), partitions.get("C").get(1));
        var limits = new IcebergCompactionDataStage.Limits(4, 8L * 1024 * 1024, 4,
                8L * 1024 * 1024, 2L * 1024 * 1024);
        var window = new IcebergCompactionGroupPlanner.Window(2, 4, 8L * 1024 * 1024);
        var grouped = new java.util.HashSet<String>();
        var result = IcebergCompactionGroupPlanner.group(table, snapshot, limits, window, order, group -> {
            var tasks = IcebergCompactionGroupCodec.decode(table, snapshot, group.metadata().bytes(),
                    group.metadata().sha256(), limits);
            assertThat(tasks).hasSize(2);
            assertThat(tasks).extracting(task -> task.file().partition().get(0, Object.class).toString())
                    .containsOnly(tasks.get(0).file().partition().get(0, Object.class).toString());
            grouped.add(tasks.get(0).file().partition().get(0, Object.class).toString());
        });
        assertThat(grouped).containsExactlyInAnyOrder("A", "C");
        assertThat(result.scannedFiles()).isEqualTo(6);
        assertThat(result.selectedFiles()).isEqualTo(4);
        assertThat(result.eligibleButDeferredFiles()).isEqualTo(2);
        assertThat(result.otherFiles()).isZero();
        assertThat(result.groups()).isEqualTo(2);
        assertThat(result.peakPartitions()).isEqualTo(2);
        assertThat(result.peakFiles()).isLessThanOrEqualTo(4);
        assertThat(result.peakMetadataBytes()).isLessThanOrEqualTo(window.metadataBytes());
    }

    @Test
    void exactFramedMetadataBudgetLimitsGroupingBeforeTheFileCountLimit() throws IOException {
        Table table = createV3Table("bounded_bytes");
        for (int file = 0; file < 6; file++) writeFile(table, "bytes", 2);
        long snapshot = table.currentSnapshot().snapshotId();
        List<Integer> frames = new ArrayList<>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            tasks.forEach(task -> frames.add(IcebergCompactionGroupCodec.framedTaskBytes(task)));
        }
        int max = frames.stream().mapToInt(Integer::intValue).max().orElseThrow();
        int min = frames.stream().mapToInt(Integer::intValue).min().orElseThrow();
        assertThat(2 * max).isLessThan(3 * min);
        long budget = 2L * max + IcebergCompactionGroupCodec.HEADER_BYTES;
        var limits = new IcebergCompactionDataStage.Limits(8, 8L * 1024 * 1024, 8,
                8L * 1024 * 1024, 2L * 1024 * 1024);
        var window = new IcebergCompactionGroupPlanner.Window(8, 8, budget);
        var exactHighWater = new java.util.concurrent.atomic.AtomicLong();
        var result = IcebergCompactionGroupPlanner.plan(table, snapshot, limits, window, group -> {
            assertThat(group.inputFiles()).isEqualTo(2);
            exactHighWater.accumulateAndGet(group.metadata().bytes().length, Math::max);
        });
        assertThat(result.selectedFiles()).isEqualTo(6);
        assertThat(result.groups()).isEqualTo(3);
        assertThat(result.peakFiles()).isEqualTo(2);
        assertThat(result.peakMetadataBytes()).isEqualTo(exactHighWater.get()).isLessThanOrEqualTo(budget);
    }

    @Test
    void metadataOnlyScaleKeepsTheSameFileWindowForTwentyThousandDescriptors() throws IOException {
        Table table = createV3Table("metadata_scale");
        writeFile(table, "seed", 1);
        long snapshot = table.currentSnapshot().snapshotId();
        String schema = SchemaParser.toJson(table.schema());
        String spec = PartitionSpecParser.toJson(table.spec());
        var residuals = ResidualEvaluator.of(table.spec(), Expressions.alwaysTrue(), true);
        long inputFileBytes = 128L * 1024 * 1024;
        int count = 20_000;
        Iterable<FileScanTask> descriptors = () -> IntStream.range(0, count).mapToObj(i -> {
            // Metadata-only scale fixture: no corresponding data is created or read, and
            // these descriptors are never offered to membership admission or execution.
            var file = DataFiles.builder(table.spec()).withFormat(FileFormat.PARQUET)
                    .withPath(table.location() + "/synthetic-metadata-only/file-" + i + ".parquet")
                    .withRecordCount(1_000).withFileSizeInBytes(inputFileBytes).build();
            return (FileScanTask) new BaseFileScanTask(file, new DeleteFile[0], schema, spec, residuals);
        }).iterator();
        var limits = new IcebergCompactionDataStage.Limits(64, 8L * 1024 * 1024 * 1024, 64,
                16L * 1024 * 1024 * 1024, 512L * 1024 * 1024);
        var window = new IcebergCompactionGroupPlanner.Window(1, 64, 256L * 1024);
        long[] files = {0};
        long[] bytes = {0};
        var result = IcebergCompactionGroupPlanner.group(table, snapshot, limits, window, descriptors, group -> {
            files[0] = Math.addExact(files[0], group.inputFiles());
            bytes[0] = Math.addExact(bytes[0], group.inputBytes());
            assertThat((long) group.metadata().bytes().length).isLessThanOrEqualTo(window.metadataBytes());
        });
        assertThat(result.scannedFiles()).isEqualTo(count);
        assertThat(result.selectedFiles()).isEqualTo(count);
        assertThat(result.eligibleButDeferredFiles()).isZero();
        assertThat(result.otherFiles()).isZero();
        assertThat(result.peakPartitions()).isOne();
        assertThat(result.peakFiles()).isEqualTo(64);
        assertThat(result.peakMetadataBytes()).isLessThanOrEqualTo(window.metadataBytes());
        assertThat(files[0]).isEqualTo(count);
        assertThat(bytes[0]).isEqualTo((long) count * inputFileBytes);
    }

    private Table createV3Table(String name) {
        return catalog.createTable(TableIdentifier.of(NAMESPACE, name), TEST_SCHEMA,
                PartitionSpec.unpartitioned(), Map.of("format-version", "3"));
    }

    private static void writeFile(Table table, String name, int rows) throws IOException {
        var partition = new org.apache.iceberg.PartitionKey(table.spec(), table.schema());
        var row = GenericRecord.create(table.schema());
        row.setField("id", 0L);
        row.setField("name", name);
        partition.partition(row);
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            for (int i = 0; i < rows; i++) {
                row.setField("id", (long) i);
                writer.write(row);
            }
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }
}
