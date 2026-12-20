package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.system.FilesTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.handle.PaimonFilesTableHandle;
import org.pangrova.protocol.v2.PaimonFilesReadContext;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK schema evolution keeps each independently executable manifest declaration local. */
class PaimonFilesSchemaScopeIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "items");
    private static final SchemaTableName FILES = new SchemaTableName("db", "items$files");
    private static final SchemaTableName PARTITIONS = new SchemaTableName("db", "items$partitions");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metadata"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };

    @TempDir java.nio.file.Path directory;

    @Test
    void independentManifestsCarryOnlyTheReadAndSelectedFileSchemas() throws Exception {
        var warehouse = new Path(directory.resolve("warehouse").toString());
        verify(directory, () -> new FileSystemCatalog(new LocalFileIO(), warehouse));
    }

    @Test
    void explicitVersionReopensTheOriginalFileAndPartitionSchemasAfterDdl() throws Exception {
        var warehouse = new Path(directory.resolve("warehouse").toString());
        String version;
        long schema;
        Map<String, Long> original;
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), warehouse)) {
            catalog.createDatabase("db", true);
            catalog.createTable(TABLE, Schema.newBuilder().column("region", DataTypes.STRING())
                    .column("id", DataTypes.BIGINT()).partitionKeys("region")
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("manifest.merge-min-count", "1000").build(), false);
            append(reload(catalog), directory, 1);
            catalog.alterTable(TABLE, SchemaChange.addColumn("camera", DataTypes.BIGINT()), false);
            var source = reload(catalog);
            append(source, directory, 2);
            version = Long.toString(source.latestSnapshot().orElseThrow().id());
            schema = source.schema().id();
            original = officialFiles(source);
            assertThat(original).hasSize(4);
            catalog.alterTable(TABLE, List.of(SchemaChange.renameColumn("camera", "renamed"),
                    SchemaChange.addColumn("depth", DataTypes.BIGINT())), false);
        }
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), warehouse);
             var registry = new PaimonSplitRegistry()) {
            var current = reload(catalog);
            var historical = current.copy(Map.of("scan.snapshot-id", version));
            assertThat(historical.schema().id()).isEqualTo(schema).isNotEqualTo(current.schema().id());
            var metadata = new PaimonMetadata(catalog, "metadata", registry);
            for (var name : List.of(FILES, PARTITIONS)) {
                var selector = metadata.getTableHandle(SESSION, name);
                var latest = metadata.bindRead(SESSION, selector);
                var reopened = metadata.bindRead(SESSION, selector.withTimeTravelSnapshot(version));
                assertThat(reopened.snapshotId()).isEqualTo(latest.snapshotId());
                assertThat(reopened.sourceIdentity()).isNotEqualTo(latest.sourceIdentity());
                var oldHandle = files(reopened.handle());
                compare(oldHandle, original, historical.schema().id());
                for (var manifest : oldHandle.manifests()) {
                    assertThat(manifest.context().getSchemasList()).allSatisfy(declaration ->
                            assertThat(declaration.getSchemaJson()).doesNotContain("renamed", "depth"));
                }
                assertThat(files(latest.handle()).manifests()).allSatisfy(manifest ->
                        assertThat(manifest.context().getReadSchemaId()).isEqualTo(current.schema().id()));
                metadata.validateReadBinding(SESSION, latest);
                metadata.validateReadBinding(SESSION, reopened);
            }
        }
    }

    @Test
    void explicitVersionsRejectMissingOrSubstitutedSnapshotObjects() throws Exception {
        var warehouse = new Path(directory.resolve("warehouse").toString());
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), warehouse);
             var registry = new PaimonSplitRegistry()) {
            catalog.createDatabase("db", true);
            catalog.createTable(TABLE, Schema.newBuilder().column("region", DataTypes.STRING())
                    .column("id", DataTypes.BIGINT()).partitionKeys("region")
                    .option("bucket", "-1").option("file.format", "parquet").build(), false);
            var source = reload(catalog);
            append(source, directory, 1);
            append(source, directory, 2);
            var snapshots = source.snapshotManager();
            var metadata = new PaimonMetadata(catalog, "metadata", registry);
            var file = metadata.getTableHandle(SESSION, FILES).withTimeTravelSnapshot("1");
            var partition = metadata.getTableHandle(SESSION, PARTITIONS).withTimeTravelSnapshot("1");
            source.fileIO().delete(snapshots.snapshotPath(1), false);
            for (var historical : List.of(file, partition)) {
                assertThatThrownBy(() -> metadata.bindRead(SESSION, historical))
                        .isInstanceOf(java.io.UncheckedIOException.class)
                        .hasRootCauseInstanceOf(java.io.FileNotFoundException.class);
            }
            try (var output = source.fileIO().newOutputStream(snapshots.snapshotPath(1), false)) {
                output.write(source.snapshot(2).toJson().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
            for (var historical : List.of(file, partition)) {
                assertThatThrownBy(() -> metadata.bindRead(SESSION, historical))
                        .isInstanceOf(IllegalStateException.class).hasMessageContaining("requested ID 1");
            }
        }
    }

    private static PaimonFilesTableHandle files(ConnectorTableHandle handle) {
        if (handle instanceof PaimonPartitionReadBinder.Handle partitions) {
            return (PaimonFilesTableHandle) partitions.input().orElseThrow().handle();
        }
        return (PaimonFilesTableHandle) handle;
    }

    static void verify(java.nio.file.Path directory, Supplier<Catalog> catalogs) throws Exception {
        long snapshot;
        long readSchema;
        Map<String, Long> expected;
        try (var catalog = catalogs.get()) {
            catalog.createDatabase("db", true);
            catalog.createTable(TABLE, Schema.newBuilder().column("region", DataTypes.STRING())
                    .column("id", DataTypes.BIGINT()).partitionKeys("region")
                    .option("bucket", "-1").option("file.format", "parquet")
                    .option("manifest.merge-min-count", "1000").build(), false);
            append(reload(catalog), directory, 1);
            catalog.alterTable(TABLE, SchemaChange.addColumn("camera", DataTypes.BIGINT()), false);
            append(reload(catalog), directory, 2);
            catalog.alterTable(TABLE, SchemaChange.addColumn("depth", DataTypes.BIGINT()), false);
            append(reload(catalog), directory, 3);
            var table = reload(catalog);
            snapshot = table.snapshotManager().latestSnapshot().id();
            readSchema = table.schema().id();
            expected = officialFiles(table);
            assertThat(expected).hasSize(6);
            assertThat(new TreeSet<>(expected.values())).hasSize(3);
        }
        String firstIdentity;
        try (var catalog = catalogs.get(); var registry = new PaimonSplitRegistry()) {
            var metadata = new PaimonMetadata(catalog, "metadata", registry);
            var files = metadata.bindRead(SESSION, metadata.getTableHandle(SESSION, FILES));
            var handle = (PaimonFilesTableHandle) files.handle();
            compare(handle, expected, readSchema);
            metadata.validateReadBinding(SESSION, files);
            firstIdentity = files.sourceIdentity();
            var selector = metadata.getTableHandle(SESSION, PARTITIONS).withTimeTravelSnapshot(Long.toString(snapshot));
            var partition = metadata.bindRead(SESSION, selector);
            compare((PaimonFilesTableHandle) ((PaimonPartitionReadBinder.Handle) partition.handle())
                    .input().orElseThrow().handle(), expected, readSchema);
            metadata.validateReadBinding(SESSION, partition);
        }
        try (var catalog = catalogs.get(); var registry = new PaimonSplitRegistry()) {
            var metadata = new PaimonMetadata(catalog, "metadata", registry);
            var selector = metadata.getTableHandle(SESSION, FILES).withTimeTravelSnapshot(Long.toString(snapshot));
            var reopened = metadata.bindRead(SESSION, selector);
            assertThat(reopened.sourceIdentity()).isEqualTo(firstIdentity);
            compare((PaimonFilesTableHandle) reopened.handle(), expected, readSchema);
            metadata.validateReadBinding(SESSION, reopened);
        }
    }

    private static void compare(PaimonFilesTableHandle handle, Map<String, Long> expected, long readSchema) {
        var actual = new HashMap<String, Long>();
        int declarations = 0;
        for (var manifest : handle.manifests()) {
            var context = manifest.context();
            assertThat(context.getReadSchemaId()).isEqualTo(readSchema);
            var required = new TreeSet<Long>();
            required.add(readSchema);
            for (var selection : context.getFilesList()) {
                var path = selection.getFileUri();
                var schema = expected.get(path);
                assertThat(schema).isNotNull();
                assertThat(actual.put(path, schema)).isNull();
                required.add(schema);
            }
            var ids = context.getSchemasList().stream().map(PaimonFilesReadContext.Schema::getSchemaId).toList();
            assertThat(ids).containsExactlyElementsOf(required);
            declarations += ids.size();
        }
        assertThat(actual).isEqualTo(expected);
        assertThat(declarations).isLessThan(handle.manifests().size() * new TreeSet<>(expected.values()).size());
    }

    private static Map<String, Long> officialFiles(FileStoreTable table) throws Exception {
        var official = new FilesTable(table);
        var builder = official.newReadBuilder()
                .withProjection(official.rowType().getFieldIndices(List.of("file_path", "schema_id")));
        var result = new HashMap<String, Long>();
        try (var reader = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
            while (reader.hasNext()) {
                var row = reader.next();
                result.put(row.getString(0).toString(), row.getLong(1));
            }
        }
        return result;
    }

    private static FileStoreTable reload(Catalog catalog) throws Exception {
        catalog.invalidateTable(TABLE);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static void append(FileStoreTable table, java.nio.file.Path directory, long value) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var disk = new IOManagerImpl(directory.resolve("spill").toString());
             var writer = builder.newWrite(); var commit = builder.newCommit()) {
            writer.withIOManager(disk);
            for (String region : List.of("east", "west")) {
                var row = new GenericRow(table.rowType().getFieldCount());
                row.setField(0, BinaryString.fromString(region));
                for (int index = 1; index < row.getFieldCount(); index++) {
                    row.setField(index, value);
                }
                writer.write(row);
            }
            commit.commit(writer.prepareCommit());
        }
    }
}
