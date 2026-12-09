package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.ColumnValue;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonCreateDefaultContractTest {
    private static final SchemaTableName NAME = new SchemaTableName("db", "events");
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        @Override public String getUser() { return "reader"; }
        @Override public Optional<String> getCatalog() { return Optional.of("metadata"); }
        @Override public Optional<String> getSchema() { return Optional.of("db"); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
    };

    @TempDir java.nio.file.Path directory;

    @Test
    void unsupportedNonNullSqlDefaultIsNotSilentlyDroppedAndOrdinaryCreateStillWorks() throws Exception {
        try (var catalog = new FileSystemCatalog(new LocalFileIO(), new Path(directory.toString()));
                var registry = new PaimonSplitRegistry()) {
            catalog.createDatabase("db", true);
            var metadata = new PaimonMetadata(catalog, "metadata", registry);
            var id = new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT);
            var priority = new ConnectorTableMetadata.Column("priority", PangrovaType.BIGINT,
                    OptionalInt.empty(), null, Optional.of(ColumnValue.of(42L)));
            var declaration = new ConnectorTableMetadata(NAME, List.of("id", "priority"), List.of(id, priority),
                    Map.of("bucket", "-1", "file.format", "parquet"));
            assertThatThrownBy(() -> metadata.createTable(SESSION, declaration))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("CREATE column DEFAULT");
            assertThat(catalog.listTables("db")).isEmpty();
            var plain = new ConnectorTableMetadata(NAME, List.of("id"), List.of(id), declaration.properties());
            metadata.createTable(SESSION, plain);
            assertThat(catalog.getTable(Identifier.create("db", "events")).rowType().getFieldNames())
                    .containsExactly("id");
        }
    }
}
