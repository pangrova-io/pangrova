package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Real Iceberg manifest rewrites preserve historical specs, data, deletes and row results. */
class IcebergManifestRewriteIntegrationTest {
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "events");
    private static final TableIdentifier TOMBSTONES = TableIdentifier.of("db", "tombstones");
    private static final TableIdentifier EMPTY = TableIdentifier.of("db", "empty_events");
    private static final Map<String, String> REWRITE = Map.of("arg0", "db.events");
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "region", Types.StringType.get()));

    @TempDir Path warehouse;

    @Test
    void ordinaryProcedureCompactsSmallManifestsAcrossHistoricalSpecs() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        var configuration = new Configuration();
        configuration.set("fs.file.impl", org.apache.hadoop.fs.RawLocalFileSystem.class.getName());
        verify(() -> new HadoopCatalog(configuration, warehouse.toString()));
    }

    static <C extends Catalog & SupportsNamespaces & AutoCloseable> void verify(Supplier<C> catalogs)
            throws Exception {
        long original;
        Map<Integer, Set<String>> originalDataManifests;
        Set<String> deleteManifests;
        Set<String> initialData;
        Set<String> physicalDeletes;
        List<Long> expected;
        try (var catalog = catalogs.get()) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.createTable(TABLE, SCHEMA, PartitionSpec.unpartitioned(),
                    Map.of("format-version", "2", TableProperties.MANIFEST_MERGE_ENABLED, "false"));
            catalog.createTable(EMPTY, SCHEMA, PartitionSpec.unpartitioned(), Map.of("format-version", "2"));
            var first = append(table, 0L, "original");
            append(table, 2L, "original");
            append(table, 4L, "original");
            addPositionDelete(table, first);
            table.updateSpec().addField("region").commit();
            table.refresh();
            append(table, 6L, "east");
            append(table, 8L, "west");
            append(table, 10L, "north");
            var selected = table.currentSnapshot();
            original = selected.snapshotId();
            originalDataManifests = dataManifestPaths(table, selected);
            assertThat(originalDataManifests).hasSize(2);
            assertThat(originalDataManifests.values()).allSatisfy(paths -> assertThat(paths).hasSize(3));
            deleteManifests = manifestPaths(selected.deleteManifests(table.io()));
            assertThat(deleteManifests).hasSize(1);
            initialData = physicalData(table, original);
            physicalDeletes = physicalDeletes(table, original);
            assertThat(initialData).hasSize(6);
            assertThat(physicalDeletes).hasSize(1);
            expected = rows(table, original);
            assertThat(expected).containsExactlyInAnyOrder(0L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L);
        }

        long published;
        try (var catalog = catalogs.get()) {
            var metadata = new IcebergMetadata(catalog, "manifest_maintenance");
            var result = metadata.executeProcedure(null, "rewrite_manifests", REWRITE).get(0);
            assertThat(result.getString("result")).isEqualTo("rewrite_manifests succeeded");
            assertThat(result.getString("rewrite_observation")).isEqualTo("COMMITTED");
            assertThat(result.getLong("manifests_before")).isEqualTo(7);
            assertThat(result.getLong("manifests_after")).isEqualTo(3);
            assertThat(result.getLong("manifests_replaced")).isEqualTo(6);
            assertThat(result.getLong("manifests_created")).isEqualTo(2);
            var table = catalog.loadTable(TABLE);
            var snapshot = table.currentSnapshot();
            published = snapshot.snapshotId();
            assertThat(result.getLong("committed_snapshot_id")).isEqualTo(published);
            assertThat(snapshot.parentId()).isEqualTo(original);
            assertThat(snapshot.operation()).isEqualTo(DataOperations.REPLACE);
            var currentData = dataManifestPaths(table, snapshot);
            assertThat(currentData.keySet()).isEqualTo(originalDataManifests.keySet());
            for (var entry : currentData.entrySet()) {
                assertThat(entry.getValue()).hasSize(1).doesNotContainAnyElementsOf(
                        originalDataManifests.get(entry.getKey()));
            }
            assertThat(manifestPaths(snapshot.deleteManifests(table.io()))).isEqualTo(deleteManifests);
            assertThat(physicalData(table, published)).isEqualTo(initialData);
            assertThat(physicalDeletes(table, published)).isEqualTo(physicalDeletes);
            assertThat(rows(table, published)).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(rows(table, original)).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(dataManifestPaths(table, table.snapshot(original))).isEqualTo(originalDataManifests);
            var noWork = metadata.executeProcedure(null, "rewrite_manifests", REWRITE).get(0);
            assertThat(noWork.getString("rewrite_observation")).isEqualTo("NO_WORK");
            assertThat(noWork.getLong("manifests_before")).isEqualTo(3);
            assertThat(noWork.getLong("manifests_after")).isEqualTo(3);
            table.refresh();
            assertThat(table.currentSnapshot().snapshotId()).isEqualTo(published);

            var empty = metadata.executeProcedure(null, "rewrite_manifests",
                    Map.of("arg0", "db.empty_events")).get(0);
            assertThat(empty.getString("rewrite_observation")).isEqualTo("NO_WORK");
            assertThat(empty.getLong("manifests_before")).isZero();
            assertThat(empty.getLong("manifests_after")).isZero();
            assertThat(catalog.loadTable(EMPTY).currentSnapshot()).isNull();
        }

        try (var catalog = catalogs.get()) {
            var table = catalog.loadTable(TABLE);
            append(table, 12L, "east");
            append(table, 14L, "west");
            var metadata = new IcebergMetadata(catalog, "manifest_maintenance");
            var second = metadata.executeProcedure(null, "rewrite_manifests", REWRITE).get(0);
            long secondId = second.getLong("committed_snapshot_id");
            table.refresh();
            String marker = table.snapshot(secondId).summary().get(IcebergManifestRewrite.REWRITE_ID);
            assertThat(marker).isNotBlank();
            try (var writer = catalogs.get()) {
                append(writer.loadTable(TABLE), 16L, "north");
            }
            // A later independent SDK append must not replace the exact manifest-operation report.
            var observed = IcebergManifestRewrite.observeAcknowledged(table, marker);
            assertThat(observed.snapshotId()).hasValue(secondId);
            assertThat(observed.counts()).hasValue(new IcebergManifestRewrite.Counts(
                    second.getLong("manifests_before"), second.getLong("manifests_after"),
                    second.getLong("manifests_replaced"), second.getLong("manifests_created")));
            assertThat(table.currentSnapshot().snapshotId()).isNotEqualTo(secondId);
            assertThat(rows(table, published)).containsExactlyInAnyOrderElementsOf(expected);
        }
        verifySingleManifestWithDeletedEntries(catalogs);
    }

    private static <C extends Catalog & SupportsNamespaces & AutoCloseable> void verifySingleManifestWithDeletedEntries(
            Supplier<C> catalogs) throws Exception {
        long source;
        Set<String> original;
        try (var catalog = catalogs.get()) {
            var table = catalog.createTable(TOMBSTONES, SCHEMA, PartitionSpec.unpartitioned(),
                    Map.of("format-version", "2", TableProperties.MANIFEST_MERGE_ENABLED, "false"));
            var first = writeFile(table, 100L, "first");
            var removed = writeFile(table, 200L, "second");
            table.newAppend().appendFile(first).appendFile(removed).commit();
            table.refresh();
            table.newDelete().deleteFile(removed).commit();
            table.refresh();
            var before = table.currentSnapshot();
            source = before.snapshotId();
            assertThat(before.dataManifests(table.io())).singleElement()
                    .satisfies(manifest -> assertThat(manifest.deletedFilesCount()).isOne());
            original = manifestPaths(before.dataManifests(table.io()));
            assertThat(rows(table, source)).containsExactlyInAnyOrder(100L, 101L);
        }
        try (var catalog = catalogs.get()) {
            var result = new IcebergMetadata(catalog, "manifest_maintenance").executeProcedure(null,
                    "rewrite_manifests", Map.of("arg0", "db.tombstones")).get(0);
            assertThat(result.getString("rewrite_observation")).isEqualTo("COMMITTED");
            assertThat(result.getLong("manifests_before")).isOne();
            assertThat(result.getLong("manifests_after")).isOne();
            assertThat(result.getLong("manifests_replaced")).isOne();
            assertThat(result.getLong("manifests_created")).isOne();
            var table = catalog.loadTable(TOMBSTONES);
            var after = table.currentSnapshot();
            assertThat(after.parentId()).isEqualTo(source);
            assertThat(after.dataManifests(table.io())).singleElement()
                    .satisfies(manifest -> {
                        assertThat(manifest.deletedFilesCount()).isZero();
                        assertThat(manifest.path()).isNotIn(original);
                    });
            assertThat(rows(table, after.snapshotId())).containsExactlyInAnyOrder(100L, 101L);
            assertThat(rows(table, source)).containsExactlyInAnyOrder(100L, 101L);
        }
    }

    private static Map<Integer, Set<String>> dataManifestPaths(Table table, Snapshot snapshot) {
        Map<Integer, Set<String>> bySpec = new HashMap<>();
        for (var manifest : snapshot.dataManifests(table.io())) {
            bySpec.computeIfAbsent(manifest.partitionSpecId(), ignored -> new HashSet<>()).add(manifest.path());
        }
        return bySpec;
    }

    private static Set<String> manifestPaths(List<ManifestFile> manifests) {
        var paths = new HashSet<String>();
        for (var manifest : manifests) paths.add(manifest.path());
        return paths;
    }

    private static Set<String> physicalData(Table table, long snapshot) throws Exception {
        var paths = new HashSet<String>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : tasks) paths.add(task.file().location());
        }
        return paths;
    }

    private static Set<String> physicalDeletes(Table table, long snapshot) throws Exception {
        var paths = new HashSet<String>();
        try (var tasks = table.newScan().useSnapshot(snapshot).planFiles()) {
            for (var task : tasks) task.deletes().forEach(delete -> paths.add(delete.location()));
        }
        return paths;
    }

    private static List<Long> rows(Table table, long snapshot) throws Exception {
        var ids = new ArrayList<Long>();
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshot).build()) {
            for (var row : rows) ids.add((Long) row.getField("id"));
        }
        return ids;
    }

    private static DataFile append(Table table, long id, String region) throws Exception {
        var file = writeFile(table, id, region);
        table.newAppend().appendFile(file).commit();
        table.refresh();
        return file;
    }

    private static DataFile writeFile(Table table, long id, String region) throws Exception {
        var row = GenericRecord.create(table.schema());
        row.setField("id", id);
        row.setField("region", region);
        var key = new PartitionKey(table.spec(), table.schema());
        key.partition(row);
        var writer = Parquet.writeData(table.io().newOutputFile(
                table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .forTable(table).schema(table.schema()).withSpec(table.spec()).withPartition(key)
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            writer.write(row);
            writer.write(row.copy(Map.of("id", id + 1)));
        }
        return writer.toDataFile();
    }

    private static void addPositionDelete(Table table, DataFile original) throws Exception {
        PositionDeleteWriter<Record> writer = Parquet.writeDeletes(table.io().newOutputFile(
                table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .withSpec(table.specs().get(original.specId())).buildPositionWriter();
        try (writer) {
            writer.write(PositionDelete.<Record>create().set(original.location(), 1));
        }
        table.newRowDelta().addDeletes(writer.toDeleteFile()).commit();
        table.refresh();
    }
}
