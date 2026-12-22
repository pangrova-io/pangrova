package org.pangrova.connector.iceberg.system;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotParser;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ConnectorSystemTable;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.HadoopTestGuard;
import org.pangrova.connector.iceberg.IcebergMetadata;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Ordinary existing SPI honors a real explicitly selected historical metadata snapshot. */
class IcebergSelectedSystemInventoryTest {
    private static final Schema SCHEMA = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    private static final TableIdentifier TABLE = TableIdentifier.of("db", "items");
    private static final SchemaTableName NAME = new SchemaTableName("db", "items");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("inventory"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir Path warehouse;

    @ParameterizedTest
    @ValueSource(strings = {"1", "2", "3"})
    void ordinaryFilesAndManifestsUseOriginalSelectedAndCapturedHead(String formatVersion) throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        verify(() -> new HadoopCatalog(new Configuration(), warehouse.toString()), formatVersion);
    }

    @Test
    void ordinaryInlineManifestPathsRetainTheOriginalSdkIoOwner() throws Exception {
        HadoopTestGuard.assumeHadoopCompatible();
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("db"));
            var table = catalog.buildTable(TABLE, SCHEMA).withProperty("format-version", "1").create();
            var file = append(table, 1);
            var committed = table.currentSnapshot();
            var committedManifests = committed.allManifests(table.io());
            var node = (ObjectNode) new ObjectMapper().readTree(SnapshotParser.toJson(committed, false));
            node.remove("manifest-list");
            var paths = node.putArray("manifests");
            committedManifests.forEach(manifest -> paths.add(manifest.path()));
            // The SDK's supported v1 inline representation of the same real committed manifest paths.
            var selected = SnapshotParser.fromJson(node.toString());
            assertThat(selected.snapshotId()).isEqualTo(committed.snapshotId());
            assertThat(selected.manifestListLocation()).isNull();
            var files = new IcebergFilesSystemTable(table, selected).rows();
            var manifests = new IcebergManifestsSystemTable(table, selected).rows();
            assertThat(files).hasSize(1);
            assertThat(files.get(0).getString("file_path")).isEqualTo(file.location());
            assertThat(manifests).hasSize(1);
            assertThat(manifests.get(0).getString("path")).isEqualTo(committedManifests.get(0).path());
            // The caller's original SDK snapshot must keep the real I/O, not merely a readable private copy.
            assertThat(selected.allManifests(table.io()).get(0).length())
                    .isEqualTo(committedManifests.get(0).length());
            var canonical = SnapshotParser.toJson(selected, false);
            var copy = SnapshotParser.fromJson(canonical);
            assertThat(new IcebergFilesSystemTable(table, copy).rows()).isEqualTo(files);
            assertThat(new IcebergManifestsSystemTable(table, copy).rows()).isEqualTo(manifests);
            assertThat(SnapshotParser.toJson(copy, false)).isEqualTo(canonical);
        }
    }

    static <C extends Catalog & SupportsNamespaces & AutoCloseable> void verify(Supplier<C> catalogs,
            String formatVersion) throws Exception {
        try (var first = catalogs.get(); var second = catalogs.get()) {
            first.createNamespace(Namespace.of("db"));
            var table = first.buildTable(TABLE, SCHEMA).withProperty("format-version", formatVersion).create();
            var a = append(table, 1);
            var originalSnapshot = table.currentSnapshot();
            long original = originalSnapshot.snapshotId();
            var encoded = SnapshotParser.toJson(originalSnapshot, false);
            var copy = SnapshotParser.fromJson(encoded);
            assertThat(copy).isNotSameAs(originalSnapshot);
            assertThat(SnapshotParser.toJson(copy, false)).isEqualTo(encoded);
            var firstFiles = new IcebergFilesSystemTable(table, originalSnapshot).rows();
            var firstManifests = new IcebergManifestsSystemTable(table, originalSnapshot).rows();
            var b = append(table, 2);
            long before = table.currentSnapshot().snapshotId();
            var oldManifests = manifestPaths(table, original);
            var beforeManifests = manifestPaths(table, before);
            assertThat(beforeManifests).isNotEqualTo(oldManifests);
            var metadata = new IcebergMetadata(second, "inventory");
            var base = metadata.getTableHandle(SESSION, NAME);
            var historical = base.withTimeTravelSnapshot(Long.toString(original));
            var historicalFiles = metadata.getSystemTable(SESSION, historical, "files").orElseThrow();
            var historicalManifests = metadata.getSystemTable(SESSION, historical, "manifests").orElseThrow();
            var capturedFiles = metadata.getSystemTable(SESSION, base, "files").orElseThrow();
            var capturedManifests = metadata.getSystemTable(SESSION, base, "manifests").orElseThrow();

            var c = append(table, 3);
            assertThat(paths(historicalFiles, "file_path")).containsExactly(a.location());
            assertThat(historicalFiles.rows()).containsExactlyInAnyOrderElementsOf(firstFiles);
            assertThat(historicalManifests.rows()).containsExactlyInAnyOrderElementsOf(firstManifests);
            assertThat(new IcebergFilesSystemTable(table, copy).rows())
                    .containsExactlyInAnyOrderElementsOf(firstFiles);
            assertThat(new IcebergManifestsSystemTable(table, copy).rows())
                    .containsExactlyInAnyOrderElementsOf(firstManifests);
            assertThat(paths(historicalManifests, "path")).containsExactlyInAnyOrderElementsOf(oldManifests);
            assertThat(paths(capturedFiles, "file_path")).containsExactlyInAnyOrder(a.location(), b.location());
            assertThat(paths(capturedManifests, "path")).containsExactlyInAnyOrderElementsOf(beforeManifests);
            var fresh = new IcebergMetadata(second, "inventory");
            var latest = fresh.getTableHandle(SESSION, NAME);
            assertThat(paths(fresh.getSystemTable(SESSION, latest, "files").orElseThrow(), "file_path"))
                    .containsExactlyInAnyOrder(a.location(), b.location(), c.location());
            assertThat(paths(fresh.getSystemTable(SESSION, latest, "manifests").orElseThrow(), "path"))
                    .containsExactlyInAnyOrderElementsOf(manifestPaths(table, table.currentSnapshot().snapshotId()));
        }
    }

    private static List<String> paths(ConnectorSystemTable table, String name) {
        return table.rows().stream().map(row -> row.getString(name)).toList();
    }

    private static List<String> manifestPaths(Table table, long snapshot) {
        return table.snapshot(snapshot).allManifests(table.io()).stream().map(file -> file.path()).toList();
    }

    private static DataFile append(Table table, long id) throws IOException {
        var writer = Parquet.writeData(table.io().newOutputFile(
                table.location() + "/data/" + UUID.randomUUID() + ".parquet"))
                .forTable(table).schema(SCHEMA).withSpec(table.spec())
                .createWriterFunc(GenericParquetWriter::create).build();
        try (writer) {
            var row = GenericRecord.create(SCHEMA);
            row.setField("id", id);
            writer.write(row);
        }
        var file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
        return file;
    }
}
