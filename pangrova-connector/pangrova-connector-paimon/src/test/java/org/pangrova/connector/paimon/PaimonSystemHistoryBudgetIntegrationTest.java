package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.SnapshotManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.enums.PaimonSystemTableKind;
import org.pangrova.connector.paimon.handle.PaimonSystemTableHandle;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real local SDK schema/tag/snapshot documents, byte-for-byte legacy evidence and bounded admission. */
class PaimonSystemHistoryBudgetIntegrationTest {
    private static final Identifier TABLE = Identifier.create("db", "orders");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return "creator"; }
        @Override public Optional<String> getCatalog() { return Optional.of("paimon"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
    };
    @TempDir java.nio.file.Path warehouse;

    @Test
    void schemasAndOptionsDoNotParseUnboundedHistoryOrReopenSelectedDocuments() throws Exception {
        try (var catalog = catalog()) {
            createHistory(catalog);
            var actual = (FileStoreTable) catalog.getTable(TABLE);
            var io = new CountingFileIO(actual.fileIO());
            var table = FileStoreTableFactory.create(io, actual.location(), actual.schema(), actual.catalogEnvironment());
            // The official listAll implementation parses the full history, even before callers pin its documents.
            io.reset();
            assertThat(table.schemaManager().listAll()).hasSize(3);
            assertThat(io.openedSchemaNames()).containsExactlyInAnyOrder("schema-0", "schema-1", "schema-2");
            io.reset();
            var objects = PaimonSystemReadBinder.capture(table, PaimonSystemTableKind.SCHEMAS,
                    PaimonSystemReadBinder.Limits.maximum());
            assertThat(objects).extracting(PaimonSystemTableHandle.MetadataObject::schemaId).containsExactly(0L, 1L, 2L);
            assertThat(io.openedSchemaNames()).containsExactly("schema-0", "schema-1", "schema-2");
            assertThat(objects).allSatisfy(object -> {
                try (var input = actual.fileIO().newInputStream(new Path(object.uri()))) {
                    byte[] bytes = input.readAllBytes();
                    assertThat(bytes).hasSize((int) object.length());
                    assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(object.sha256());
                }
            });
            io.reset();
            assertThat(PaimonSystemReadBinder.capture(table, PaimonSystemTableKind.OPTIONS,
                    PaimonSystemReadBinder.Limits.maximum())).containsExactly(objects.get(2));
            assertThat(io.openedSchemaNames()).containsExactly("schema-2");

            // Excess identities are detected before any selected schema object is opened.
            io.reset();
            assertThatThrownBy(() -> PaimonSystemReadBinder.capture(table, PaimonSystemTableKind.SCHEMAS,
                    new PaimonSystemReadBinder.Limits(2, 1024 * 1024L, 1024 * 1024L, 64)))
                    .isInstanceOf(ConnectorException.class).hasMessageContaining("object count budget");
            assertThat(io.openedSchemaNames()).isEmpty();
            // The private selection already read the first document; the next one must not be opened.
            io.reset();
            long firstTwo = objects.get(0).length() + objects.get(1).length();
            assertThatThrownBy(() -> PaimonSystemReadBinder.capture(table, PaimonSystemTableKind.SCHEMAS,
                    new PaimonSystemReadBinder.Limits(3, firstTwo - 1, 1024 * 1024L, 64)))
                    .isInstanceOf(ConnectorException.class).hasMessageContaining("total encoded bytes budget");
            assertThat(io.openedSchemaNames()).containsExactly("schema-0");
            io.reset();
            int firstPath = objects.get(0).uri().getBytes(StandardCharsets.UTF_8).length;
            assertThatThrownBy(() -> PaimonSystemReadBinder.capture(table, PaimonSystemTableKind.SCHEMAS,
                    new PaimonSystemReadBinder.Limits(3, 1024 * 1024L, firstPath - 1L, 64)))
                    .isInstanceOf(ConnectorException.class).hasMessageContaining("identity bytes budget");
            assertThat(io.openedSchemaNames()).isEmpty();
        }
    }

    @Test
    void systemBindingsKeepHistoricalWireAndExactSelectedCutoff() throws Exception {
        try (var catalog = catalog(); var registry = new PaimonSplitRegistry()) {
            createHistory(catalog);
            var actual = (FileStoreTable) catalog.getTable(TABLE);
            var metadata = new PaimonMetadata(catalog, "paimon", registry);
            var history = PaimonSystemReadBinder.Limits.maximum();
            var views = Map.of(PaimonSystemTableKind.SNAPSHOTS, 2, PaimonSystemTableKind.TAGS, 2,
                    PaimonSystemTableKind.SCHEMAS, 3, PaimonSystemTableKind.OPTIONS, 1);
            for (var view : views.entrySet()) {
                var selector = metadata.getTableHandle(SESSION, new SchemaTableName("db", "orders$" + view.getKey().suffix()));
                var selected = metadata.bindRead(SESSION, selector);
                var handle = (PaimonSystemTableHandle) selected.handle();
                assertThat(handle.objects()).hasSize(view.getValue());
                assertThat(handle.objects()).isEqualTo(PaimonSystemReadBinder.capture(actual, view.getKey(), history));
                assertThat(selected.sourceIdentity()).isEqualTo(legacyIdentity(actual, handle.objects()));
                assertThat(selected.statistics().sourceWorkUnits()).isEqualTo(view.getValue().longValue());
                assertThat(selected.statistics().rowCount()).isEqualTo(
                        view.getKey() == PaimonSystemTableKind.OPTIONS ? -1L : view.getValue().longValue());
                metadata.validateReadBinding(SESSION, selected);
            }
            var schemas = metadata.getTableHandle(SESSION, new SchemaTableName("db", "orders$schemas"));
            var original = metadata.bindRead(SESSION, schemas);
            catalog.alterTable(TABLE, List.of(SchemaChange.addColumn("later", DataTypes.BIGINT())), false);
            var evolved = metadata.bindRead(SESSION, schemas);
            assertThat(((PaimonSystemTableHandle) original.handle()).objects()).hasSize(3);
            assertThat(((PaimonSystemTableHandle) evolved.handle()).objects()).hasSize(4);
            assertThat(evolved.sourceIdentity()).isNotEqualTo(original.sourceIdentity());
            metadata.validateReadBinding(SESSION, original);
            var current = (FileStoreTable) catalog.getTable(TABLE);
            for (var kind : List.of(PaimonSystemTableKind.SNAPSHOTS, PaimonSystemTableKind.TAGS)) {
                assertThatThrownBy(() -> PaimonSystemReadBinder.capture(current, kind,
                        new PaimonSystemReadBinder.Limits(1, 1024 * 1024L, 1024 * 1024L, 64)))
                        .isInstanceOf(ConnectorException.class).hasMessageContaining("object count budget");
            }
        }
    }

    @Test
    void officialLocalHistoryMatchesSdkThroughHintFallbackAndCountsNonmatchingEntries() throws Exception {
        try (var catalog = catalog()) {
            createHistory(catalog);
            var actual = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(actual.fileIO()).isExactlyInstanceOf(LocalFileIO.class);
            var io = (LocalFileIO) actual.fileIO();
            var snapshots = actual.snapshotManager();
            Files.writeString(io.toFile(new Path(snapshots.snapshotDirectory(), "snapshot-not-an-id")).toPath(), "ignore");
            Files.writeString(io.toFile(new Path(snapshots.snapshotDirectory(), ".history-β")).toPath(), "ignore");
            Files.writeString(io.toFile(new Path(actual.schemaManager().schemaDirectory(), "schema-not-an-id")).toPath(),
                    "ignore");
            Files.writeString(io.toFile(new Path(actual.schemaManager().schemaDirectory(), "unrelated-空间")).toPath(),
                    "ignore");
            Files.writeString(io.toFile(new Path(actual.tagManager().tagDirectory(), "unrelated-β")).toPath(), "ignore");
            // A future schema filename stays outside the already loaded table's selected schema cutoff.
            Files.writeString(io.toFile(new Path(actual.schemaManager().schemaDirectory(), "schema-999")).toPath(), "later");

            // Force the unchanged SDK listing route while preserving the actual table and catalog environment.
            var sdk = FileStoreTableFactory.create(new CountingFileIO(io), actual.location(), actual.schema(),
                    actual.catalogEnvironment());
            var limits = new PaimonSystemReadBinder.Limits(4, 1024 * 1024L, 1024 * 1024L, 64);
            for (long hint : List.of(2L, 1L, 0L)) {
                if (hint == 0L) snapshots.deleteLatestHint();
                else snapshots.commitLatestHint(hint);
                assertThat(snapshots.latestSnapshotId()).isEqualTo(2L);
                // The official SDK's latest-ID fallback must itself be bounded, not only the later history scan.
                var fallbackIo = new PaimonLocalHistoryFileIO(io, snapshots.snapshotDirectory(),
                        SnapshotManager.SNAPSHOT_PREFIX,
                        new PaimonSystemReadBinder.Limits(4, 1024 * 1024L, 1024 * 1024L, 2));
                var boundedManager = new SnapshotManager(fallbackIo, snapshots.tablePath(), snapshots.branch(),
                        actual.catalogEnvironment().snapshotLoader(), null);
                if (hint == 2L) {
                    assertThat(boundedManager.latestSnapshotId()).isEqualTo(2L);
                } else {
                    assertThatThrownBy(boundedManager::latestSnapshotId).isInstanceOf(ConnectorException.class)
                            .hasMessageContaining("examined directory entry count budget");
                }
                for (var kind : List.of(PaimonSystemTableKind.SNAPSHOTS, PaimonSystemTableKind.SCHEMAS,
                        PaimonSystemTableKind.TAGS)) {
                    var expected = PaimonSystemReadBinder.capture(sdk, kind, limits);
                    var selected = PaimonSystemReadBinder.capture(actual, kind, limits);
                    assertThat(selected).containsExactlyElementsOf(expected);
                    assertThat(legacyIdentity(actual, selected)).isEqualTo(legacyIdentity(actual, expected));
                    assertThat(selected).hasSize(kind == PaimonSystemTableKind.SCHEMAS ? 3 : 2);
                    // Not selected-object count: every examined entry, including skipped names and hints, is bounded.
                    assertThatThrownBy(() -> PaimonSystemReadBinder.capture(actual, kind,
                            new PaimonSystemReadBinder.Limits(4, 1024 * 1024L, 1024 * 1024L, 2)))
                            .isInstanceOf(ConnectorException.class).hasMessageContaining("examined directory entry count budget");
                }
                assertThat(PaimonSystemReadBinder.capture(actual, PaimonSystemTableKind.TAGS, limits))
                        .extracting(PaimonSystemTableHandle.MetadataObject::tagName).containsExactly("v-z", "v-β");
            }
        }
    }

    @Test
    void emptyLocalHistoryPreservesSdkEmptySnapshotAndTagSelection() throws Exception {
        try (var catalog = catalog()) {
            catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT()).build(), false);
            var actual = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(actual.snapshotManager().latestSnapshotId()).isNull();
            var limits = PaimonSystemReadBinder.Limits.maximum();
            assertThat(PaimonSystemReadBinder.capture(actual, PaimonSystemTableKind.SNAPSHOTS, limits)).isEmpty();
            assertThat(PaimonSystemReadBinder.capture(actual, PaimonSystemTableKind.TAGS, limits)).isEmpty();
            assertThat(PaimonSystemReadBinder.capture(actual, PaimonSystemTableKind.SCHEMAS, limits))
                    .extracting(PaimonSystemTableHandle.MetadataObject::schemaId).containsExactly(0L);
        }
    }

    private Catalog catalog() throws Exception {
        var options = new Options();
        options.setString("warehouse", warehouse.resolve("metadata with 空间").toString());
        var catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        catalog.createDatabase("db", false);
        return catalog;
    }

    private static void createHistory(Catalog catalog) throws Exception {
        catalog.createTable(TABLE, Schema.newBuilder().column("id", DataTypes.BIGINT())
                .column("name", DataTypes.STRING()).primaryKey("id").option("bucket", "1")
                .option("file.format", "parquet").build(), false);
        var table = (FileStoreTable) catalog.getTable(TABLE);
        write(table, 1L);
        write(table, 2L);
        table.tagManager().createTag(table.snapshotManager().snapshot(1), "v-β", null, List.of(), false);
        table.tagManager().createTag(table.snapshotManager().snapshot(2), "v-z", null, List.of(), false);
        catalog.alterTable(TABLE, List.of(SchemaChange.addColumn("extra", DataTypes.STRING())), false);
        catalog.alterTable(TABLE, List.of(SchemaChange.addColumn("more", DataTypes.BIGINT())), false);
    }

    private static void write(FileStoreTable table, long id) throws Exception {
        var builder = table.newBatchWriteBuilder();
        try (var writer = builder.newWrite()) {
            writer.write(GenericRow.of(id, BinaryString.fromString("event")));
            var messages = writer.prepareCommit();
            try (var commit = builder.newCommit()) {
                commit.commit(messages);
            }
        }
    }

    private static String legacyIdentity(FileStoreTable table, List<PaimonSystemTableHandle.MetadataObject> objects) {
        var evidence = new StringBuilder(table.uuid()).append('\0').append(table.location());
        for (var object : objects) {
            evidence.append('\0').append(object.snapshotId()).append('\0')
                    .append(object.schemaId()).append('\0').append(object.tagName())
                    .append('\0').append(object.uri()).append('\0').append(object.length())
                    .append('\0').append(object.sha256());
        }
        return Sha256Digests.sha256Hex(evidence.toString());
    }

    /** Read-only observer of actual SDK FileIO calls, not a synthetic directory or metadata document. */
    private static final class CountingFileIO implements FileIO {
        private static final long serialVersionUID = 1L;
        private final FileIO delegate;
        private final List<String> opened = new ArrayList<>();

        private CountingFileIO(FileIO delegate) { this.delegate = delegate; }
        private void reset() { opened.clear(); }
        private List<String> openedSchemaNames() {
            return opened.stream().filter(name -> name.startsWith("schema-")).toList();
        }

        @Override public SeekableInputStream newInputStream(Path path) throws IOException {
            opened.add(path.getName());
            return delegate.newInputStream(path);
        }
        @Override public FileStatus getFileStatus(Path path) throws IOException { return delegate.getFileStatus(path); }
        @Override public FileStatus[] listStatus(Path path) throws IOException { return delegate.listStatus(path); }
        @Override public boolean exists(Path path) throws IOException { return delegate.exists(path); }
        @Override public boolean isObjectStore() { return delegate.isObjectStore(); }
        @Override public void configure(CatalogContext context) { throw new UnsupportedOperationException(); }
        @Override public PositionOutputStream newOutputStream(Path path, boolean overwrite) {
            throw new UnsupportedOperationException();
        }
        @Override public boolean delete(Path path, boolean recursive) { throw new UnsupportedOperationException(); }
        @Override public boolean mkdirs(Path path) { throw new UnsupportedOperationException(); }
        @Override public boolean rename(Path source, Path target) { throw new UnsupportedOperationException(); }
    }
}
