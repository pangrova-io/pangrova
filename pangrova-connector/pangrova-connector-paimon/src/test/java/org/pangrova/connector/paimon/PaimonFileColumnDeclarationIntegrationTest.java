package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.connector.api.enums.FileColumnStorageMode;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual Paimon SDK historical schema options, without a data or managed payload read. */
class PaimonFileColumnDeclarationIntegrationTest {
    private static final String FILE = FileColumnDeclaration.COLUMN_PREFIX;
    private static final String STORAGE = FileColumnDeclaration.STORAGE_PREFIX;
    private static final SchemaTableName NAME = new SchemaTableName("db", "corpus");
    private static final Identifier ID = Identifier.create("db", "corpus");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return "fixture"; }
        @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
        @Override public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }
    };

    @TempDir java.nio.file.Path warehouse;

    @Test
    void actualPaimonCurrentAndHistoricalSchemaOptionsProveFileOwnershipWithoutDataRead() throws Exception {
        var io = new CountingDataIo();
        try (var catalog = new FileSystemCatalog(io, new Path(warehouse.toString()));
                var registry = new PaimonSplitRegistry()) {
            catalog.createDatabase("db", false);
            var metadata = new PaimonMetadata(catalog, "lake", registry);
            metadata.createTable(SESSION, declaration(properties()));
            var table = (FileStoreTable) catalog.getTable(ID);
            assertThat(metadata.getFileColumnDeclarations(SESSION, metadata.getTableHandle(SESSION, NAME)))
                    .containsExactly(new FileColumnDeclaration("managed", FileColumnStorageMode.MANAGED),
                            new FileColumnDeclaration("external", FileColumnStorageMode.EXTERNAL));
            var builder = table.newBatchWriteBuilder();
            try (var writer = builder.newWrite(); var commit = builder.newCommit()) {
                // Only an ordinary null-FILE SDK row establishes the historical schema snapshot.
                writer.write(GenericRow.of(1L, null, null, null));
                commit.commit(writer.prepareCommit());
            }
            long version = table.snapshotManager().latestSnapshotId();
            catalog.alterTable(ID, List.of(SchemaChange.removeOption(FILE + "managed"),
                    SchemaChange.removeOption(STORAGE + "managed"),
                    SchemaChange.setOption(STORAGE + "external", "MANAGED")), false);
            var live = metadata.getTableHandle(SESSION, NAME);
            int before = io.dataReads.get();
            assertThat(metadata.getFileColumnDeclarations(SESSION, live))
                    .containsExactly(new FileColumnDeclaration("external", FileColumnStorageMode.MANAGED));
            assertThat(metadata.getFileColumnDeclarations(SESSION, live.withTimeTravelSnapshot(Long.toString(version))))
                    .containsExactly(new FileColumnDeclaration("managed", FileColumnStorageMode.MANAGED),
                            new FileColumnDeclaration("external", FileColumnStorageMode.EXTERNAL));
            assertThat(io.dataReads.get()).isEqualTo(before);
        }
    }

    @Test
    void malformedFileCreateDoesNotAllocateAnSdkTable() throws Exception {
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), new Path(warehouse.toString()));
                var registry = new PaimonSplitRegistry()) {
            catalog.createDatabase("db", false);
            var metadata = new PaimonMetadata(catalog, "lake", registry);
            assertThatThrownBy(() -> metadata.createTable(SESSION, declaration(
                    Map.of(FILE + "id", "true", STORAGE + "id", "MANAGED"))))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("canonical FILE");
            assertThatThrownBy(() -> catalog.getTable(ID)).isInstanceOf(Catalog.TableNotExistException.class);
        }
    }

    private static Map<String, String> properties() {
        return Map.of(FILE + "managed", "true", STORAGE + "managed", "MANAGED", FILE + "external", "true");
    }

    private static ConnectorTableMetadata declaration(Map<String, String> properties) {
        var options = new LinkedHashMap<>(properties);
        options.put("bucket", "-1");
        options.put("file.format", "parquet");
        var columns = List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT),
                file("managed"), file("external"), file("plain"));
        return new ConnectorTableMetadata(NAME, columns.stream().map(ConnectorTableMetadata.Column::name).toList(),
                columns, options);
    }

    private static ConnectorTableMetadata.Column file(String name) {
        return new ConnectorTableMetadata.Column(name, PangrovaType.STRUCT, OptionalInt.empty(),
                PangrovaTypeConverter.fromSqlTypeName("FILE"));
    }

    private static final class CountingDataIo extends LocalFileIO {
        private final AtomicInteger dataReads = new AtomicInteger();

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            if (path.getName().endsWith(".parquet")) dataReads.incrementAndGet();
            return super.newInputStream(path);
        }
    }
}
