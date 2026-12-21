package org.pangrova.connector.iceberg.system;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.IcebergMaintenanceProcedures;
import org.pangrova.connector.iceberg.write.IcebergDeleteWriter;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Normal real SDK file lifecycle, including shared equality and positional delete descriptors. */
class IcebergLiveFilesSystemTableTest {
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "items");
    private static final SchemaTableName NAME = new SchemaTableName("db", "items");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("files"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir Path warehouse;

    @Test
    void ordinaryConnectorFilesShowsBothDataAndDistinctLiveDeleteFiles() throws IOException {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            verify(catalog);
        }
    }

    static <C extends Catalog & SupportsNamespaces> void verify(C catalog) throws IOException {
        catalog.createNamespace(Namespace.of("db"));
        var table = catalog.buildTable(TABLE, SCHEMA).withProperty("format-version", "2").create();
        var first = append(table, 0, 1, 2, 3);
        var second = append(table, 4, 5, 6, 7);
        var value = GenericRecord.create(SCHEMA);
        value.setField("id", 6L);
        var equality = IcebergDeleteWriter.buildEqualityDeleteFile(table, new int[]{1}, SCHEMA, List.of(value));
        table.newRowDelta().addDeletes(equality).commit();
        var position = IcebergDeleteWriter.buildPositionDeleteFile(table, first.location(), List.of(1L));
        table.newRowDelta().addDeletes(position).commit();
        var later = append(table, 9, 10);
        table.refresh();
        long snapshot = table.currentSnapshot().snapshotId();
        var files = new IcebergMetadata(catalog, "files");
        var handle = files.getTableHandle(SESSION, NAME);
        var system = files.getSystemTable(SESSION, handle, "files").orElseThrow();
        assertThat(system.columns()).containsExactly(
                "content", "file_path", "file_format", "record_count", "file_size_in_bytes");
        var rows = system.rows();
        assertThat(rows).hasSize(5);
        for (var expected : List.<ContentFile<?>>of(first, second, later, equality, position)) {
            assertThat(rows.stream().filter(row -> expected.location().equals(row.getString("file_path"))))
                    .singleElement().satisfies(row -> {
                        assertThat(row.getString("content")).isEqualTo(expected.content().name());
                        assertThat(row.getString("file_format")).isEqualTo(expected.format().name());
                        assertThat(row.getLong("record_count")).isEqualTo(expected.recordCount());
                        assertThat(row.getLong("file_size_in_bytes")).isEqualTo(expected.fileSizeInBytes());
                    });
        }
        assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
        verifyManifestCounts(catalog, table, true);
        var compacted = new IcebergMaintenanceProcedures(catalog)
                .execute("compact", Map.of("arg0", "db.items")).get(0);
        assertThat(compacted.getLong("delete_files_removed")).isEqualTo(2L);
        var current = catalog.loadTable(TABLE);
        current.refresh();
        assertThat(current.currentSnapshot().parentId()).isEqualTo(snapshot);
        var reopened = new IcebergMetadata(catalog, "files");
        var currentRows = reopened.getSystemTable(SESSION, reopened.getTableHandle(SESSION, NAME), "files")
                .orElseThrow().rows();
        assertThat(currentRows).isNotEmpty().allSatisfy(row ->
                assertThat(row.getString("content")).isEqualTo("DATA"));
        try (var tasks = current.newScan().planFiles()) {
            assertThat(currentRows.stream().map(row -> row.getString("file_path")).toList())
                    .containsExactlyInAnyOrderElementsOf(java.util.stream.StreamSupport
                            .stream(tasks.spliterator(), false).map(task -> task.file().location()).toList());
        }
        verifyManifestCounts(catalog, current, false);
    }

    private static void verifyManifestCounts(Catalog catalog, Table table, boolean expectAddedDeletes)
            throws IOException {
        var metadata = new IcebergMetadata(catalog, "files");
        var handle = metadata.getTableHandle(SESSION, NAME);
        var system = metadata.getSystemTable(SESSION, handle, "manifests").orElseThrow();
        assertThat(system.columns()).containsExactly(
                "path", "length", "partition_spec_id", "added_snapshot_id", "added_data_files_count");
        var rows = system.rows();
        var official = officialAddedDataCounts(table);
        var manifests = table.currentSnapshot().allManifests(table.io());
        assertThat(rows).hasSize(manifests.size()).hasSize(official.size());
        if (expectAddedDeletes) {
            assertThat(manifests).anyMatch(manifest -> manifest.content() == ManifestContent.DELETES
                    && manifest.addedFilesCount() > 0);
        }
        for (var manifest : manifests) {
            assertThat(rows.stream().filter(row -> manifest.path().equals(row.getString("path"))))
                    .singleElement().satisfies(row -> {
                        assertThat(row.getLong("length")).isEqualTo(manifest.length());
                        assertThat(row.getInt("partition_spec_id")).isEqualTo(manifest.partitionSpecId());
                        assertThat(row.getLong("added_snapshot_id")).isEqualTo(manifest.snapshotId());
                        assertThat(row.getInt("added_data_files_count")).isEqualTo(official.get(manifest.path()));
                        if (manifest.content() == ManifestContent.DELETES) {
                            assertThat(row.getInt("added_data_files_count")).isZero();
                        }
                    });
        }
    }

    private static Map<String, Integer> officialAddedDataCounts(Table table) throws IOException {
        var scan = MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.MANIFESTS).newScan()
                .useSnapshot(table.currentSnapshot().snapshotId()).select("path", "added_data_files_count");
        var schema = scan.schema();
        var path = schema.accessorForField(schema.findField("path").fieldId());
        var count = schema.accessorForField(schema.findField("added_data_files_count").fieldId());
        var expected = new HashMap<String, Integer>();
        try (var tasks = scan.planFiles()) {
            for (var task : tasks) {
                try (var rows = task.asDataTask().rows()) {
                    for (var row : rows) {
                        assertThat(expected.put(path.get(row).toString(), (Integer) count.get(row))).isNull();
                    }
                }
            }
        }
        return expected;
    }

    private static DataFile append(Table table, long... ids) throws IOException {
        var writer = Parquet.writeData(table.io().newOutputFile(
                table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .forTable(table).schema(SCHEMA).withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            for (long id : ids) {
                var row = GenericRecord.create(SCHEMA);
                row.setField("id", id);
                writer.write(row);
            }
        }
        var file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
        return file;
    }
}
