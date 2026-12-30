package org.pangrova.coordinator.materialization;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.types.enums.PangrovaType;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Uses the real connector CREATE and beginInsert handles across independent SDK catalog instances. */
class CreatedMaterializationTargetTest {
    private static final String SCHEMA = org.pangrova.materialization.api.domain.InternalNamespace.SCHEMA_NAME;
    private static final String CANDIDATE = "__pangrova_mat_0123456789abcdef0123456789abcdef";
    private static final String FINGERPRINT = "01".repeat(32);
    private static final QualifiedTableName NAME = new QualifiedTableName("lake", SCHEMA, CANDIDATE);
    private static final CatalogDeploymentIdentity DEPLOYMENT = new CatalogDeploymentIdentity("lake", "deploy-a", 1);
    private static final SchemaTableName TABLE = new SchemaTableName(SCHEMA, CANDIDATE);
    private static final TableIdentifier SDK_TABLE = TableIdentifier.of(SCHEMA, CANDIDATE);
    private static final ConnectorTableMetadata DECLARATION = new ConnectorTableMetadata(TABLE, List.of("id"),
            List.of(new ConnectorTableMetadata.Column("id", PangrovaType.BIGINT)), Map.of("format-version", "2"));
    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override public String getUser() { return "definer"; }
        @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
        @Override public Optional<String> getSchema() { return Optional.of(SCHEMA); }
        @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant-a"); }
        @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
    };

    @TempDir Path warehouse;

    @Test
    void independentlyOpenedSdkCatalogCannotClaimRecreatedTable() throws Exception {
        try (var creator = new HadoopCatalog(new Configuration(), warehouse.toString());
                var writer = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            creator.createNamespace(Namespace.of(SCHEMA));
            var create = new IcebergMetadata(creator, "lake");
            var insert = new IcebergMetadata(writer, "lake");
            var staged = create.prepareCreateTable(SESSION, DECLARATION);
            var original = staged.output();
            var target = CreatedMaterializationTarget.commitOriginal(NAME, DEPLOYMENT, DEPLOYMENT, FINGERPRINT, staged);
            var observed = insert.getTableHandle(SESSION, TABLE);
            var actual = target.allocate(DEPLOYMENT, FINGERPRINT, insert, SESSION, observed);
            assertThat(actual.tableIdentity()).isEqualTo(original.tableIdentity());
            assertThatThrownBy(() -> target.allocate(new CatalogDeploymentIdentity("lake", "other", 1),
                    FINGERPRINT, insert, SESSION, observed)).hasMessageContaining("deployment changed");
            assertThatThrownBy(() -> target.allocate(DEPLOYMENT, "02".repeat(32), insert, SESSION, observed))
                    .hasMessageContaining("deployment changed");
            assertThat(writer.dropTable(SDK_TABLE, true)).isTrue();
            create.createTable(SESSION, DECLARATION);
            var replacement = insert.getTableHandle(SESSION, TABLE);
            assertThatThrownBy(() -> target.allocate(DEPLOYMENT, FINGERPRINT, insert, SESSION, replacement))
                    .hasMessageContaining("not the physical table layout");
        }
    }

    @Test void rejectsSortOnlyChangeWhileTableSchemaPartitionAndUuidAreIdentical() throws Exception { changed(0); }
    @Test void rejectsPartitionOnlyChangeWhileTableSchemaAndUuidAreIdentical() throws Exception { changed(1); }
    @Test void rejectsSchemaOnlyChangeWhileTableUuidIsIdentical() throws Exception { changed(2); }

    private void changed(int type) throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of(SCHEMA));
            var connector = new IcebergMetadata(catalog, "lake");
            var prepared = connector.prepareCreateTable(SESSION, DECLARATION);
            var first = prepared.output().tableIdentity().orElseThrow();
            var target = CreatedMaterializationTarget.commitOriginal(NAME, DEPLOYMENT, DEPLOYMENT, FINGERPRINT, prepared);
            var sdk = catalog.loadTable(SDK_TABLE);
            switch (type) {
                case 0 -> sdk.replaceSortOrder().asc("id").commit();
                case 1 -> sdk.updateSpec().addField("id").commit();
                case 2 -> sdk.updateSchema().addColumn("other", Types.StringType.get()).commit();
                default -> throw new AssertionError();
            }
            var got = connector.getTableHandle(SESSION, TABLE);
            var current = connector.getTableIdentity(SESSION, got).orElseThrow();
            assertThat(current.formatTableUuid()).isEqualTo(first.formatTableUuid());
            if (type != 2) assertThat(current).isEqualTo(first);
            assertThatThrownBy(() -> target.allocate(DEPLOYMENT, FINGERPRINT, connector, SESSION, got))
                    .hasMessageContaining("not the physical table layout");
        }
    }
}
