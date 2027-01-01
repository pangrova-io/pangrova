package org.pangrova.connector.iceberg;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.SortDirection;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.enums.PangrovaType;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IcebergPreparedTableCreateTest {
    private static final String SCHEMA = "examples";
    private static final String TABLE = "events";
    private static final TableIdentifier ID = TableIdentifier.of(SCHEMA, TABLE);
    private static final ConnectorTableMetadata DECLARATION = new ConnectorTableMetadata(
            new SchemaTableName(SCHEMA, TABLE), List.of("id"),
            List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)),
            Map.of("format-version", "2", "partition-by", "id", "sorted-by", "id:desc"));
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return "definer"; }
        @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
        @Override public Optional<String> getSchema() { return Optional.of(SCHEMA); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant-a"); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
    };

    @TempDir Path warehouse;

    @Test
    void sortedCreatePublishesExactlyOneVersion() throws Exception {
        try (var sdk = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            sdk.createNamespace(Namespace.of(SCHEMA));
            var output = new IcebergMetadata(sdk, "lake").createTable(SESSION, DECLARATION);
            var current = sdk.loadTable(ID);
            var original = output.tableIdentity().orElseThrow();
            assertThat(current.uuid().toString()).isEqualTo(original.formatTableUuid());
            assertThat(current.location()).isEqualTo(original.location());
            assertThat(current.schema().findField("id").type().typeId())
                    .isEqualTo(org.apache.iceberg.types.Type.TypeID.LONG);
            assertThat(current.spec().fields()).hasSize(1);
            assertThat(current.spec().fields().get(0).name()).isEqualTo("id");
            assertThat(((HasTableOperations) current).operations().current().formatVersion()).isEqualTo(2);
            var connector = new IcebergMetadata(sdk, "lake");
            var currentHandle = connector.getTableHandle(SESSION, new SchemaTableName(SCHEMA, TABLE));
            assertThat(connector.getTableIdentity(SESSION, currentHandle)).contains(original);
            assertThat(current.sortOrder().fields()).hasSize(1);
            assertThat(current.sortOrder().fields().get(0).direction()).isEqualTo(SortDirection.DESC);
            try (var files = Files.list(warehouse.resolve(SCHEMA).resolve(TABLE).resolve("metadata"))) {
                assertThat(files.filter(path -> path.getFileName().toString().endsWith(".metadata.json")).count())
                        .isEqualTo(1);
            }
        }
    }

    @Test
    void competingCreatesCannotInheritThePublishedIncarnation() throws Exception {
        try (var first = new HadoopCatalog(new Configuration(), warehouse.toString());
                var second = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            first.createNamespace(Namespace.of(SCHEMA));
            var a = new IcebergMetadata(first, "lake");
            var b = new IcebergMetadata(second, "lake");
            var original = a.prepareCreateTable(SESSION, DECLARATION);
            var competing = b.prepareCreateTable(SESSION, DECLARATION);
            var originalId = original.output().tableIdentity().orElseThrow().formatTableUuid();
            var competitorId = competing.output().tableIdentity().orElseThrow().formatTableUuid();
            assertThat(originalId).isNotEqualTo(competitorId);
            assertThat(first.tableExists(ID)).isFalse();

            assertThat(original.commit()).isSameAs(original.output());
            assertThatThrownBy(competing::commit).isInstanceOf(RuntimeException.class);
            assertThatThrownBy(competing::commit).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("already consumed");
            assertThat(second.loadTable(ID).uuid().toString()).isEqualTo(originalId);

            assertThat(second.dropTable(ID, true)).isTrue();
            var replacement = b.createTable(SESSION, DECLARATION);
            assertThat(replacement.tableIdentity().orElseThrow().formatTableUuid()).isNotEqualTo(originalId);
            assertThat(original.output().tableIdentity().orElseThrow().formatTableUuid()).isEqualTo(originalId);
            assertThatThrownBy(original::commit).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("already consumed");
        }
    }
}
