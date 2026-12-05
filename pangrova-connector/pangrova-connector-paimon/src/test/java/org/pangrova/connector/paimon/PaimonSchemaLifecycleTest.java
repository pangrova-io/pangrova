package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.exception.SchemaNotEmptyException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.session.ConnectorSession;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Proves the schema lifecycle contract against a real Paimon filesystem catalog.
 *
 * <p>The Paimon filesystem catalog discards database properties, so this fixture proves the
 * outcomes that do not depend on property publication: typed absence, typed conflict, typed
 * non-empty refusal, and the rejection of a declaration the catalog cannot publish. Property
 * publication and mutation are proven against a catalog that stores them in
 * {@link PaimonSchemaPropertyLifecycleIntegrationTest}.</p>
 */
class PaimonSchemaLifecycleTest {

    @TempDir
    Path warehouse;

    private Catalog catalog;
    private PaimonMetadata metadata;

    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override
        public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }

        @Override public String getUser() { return "test"; }
        @Override public Optional<String> getCatalog() { return Optional.of("test_catalog"); }
        @Override public Optional<String> getSchema() { return Optional.empty(); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
    };

    @BeforeEach
    void setUp() {
        Options options = new Options();
        options.set("warehouse", warehouse.toUri().toString());
        catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        metadata = new PaimonMetadata(catalog, "test_catalog", new PaimonSplitRegistry());
    }

    @Test
    void createWithoutPropertiesPublishesAnEmptyPropertySet() {
        metadata.createSchema(SESSION, "empty_db", Map.of());

        assertThat(metadata.schemaProperties(SESSION, "empty_db")).contains(Map.of());
        assertThat(metadata.listSchemaNames(SESSION)).contains("empty_db");
    }

    @Test
    void duplicateCreateIsATypedConflict() {
        metadata.createSchema(SESSION, "dup_db", Map.of());

        assertThatThrownBy(() -> metadata.createSchema(SESSION, "dup_db", Map.of()))
                .isInstanceOf(SchemaAlreadyExistsException.class)
                .hasMessageContaining("dup_db");
    }

    @Test
    void declaredPropertiesAreRejectedWhenTheCatalogCannotPublishThem() {
        assertThatThrownBy(() -> metadata.createSchema(SESSION, "props_db", Map.of("owner", "analytics")))
                .isInstanceOf(ConnectorException.class)
                .hasMessageContaining("owner");

        assertThat(metadata.listSchemaNames(SESSION)).doesNotContain("props_db");
        assertThatThrownBy(() -> metadata.schemaProperties(SESSION, "props_db"))
                .isInstanceOf(SchemaNotFoundException.class);
    }

    @Test
    void dropRemovesAnEmptyDatabase() {
        metadata.createSchema(SESSION, "drop_db", Map.of());

        metadata.dropSchema(SESSION, "drop_db");

        assertThat(metadata.listSchemaNames(SESSION)).doesNotContain("drop_db");
        assertThatThrownBy(() -> metadata.schemaProperties(SESSION, "drop_db"))
                .isInstanceOf(SchemaNotFoundException.class);
    }

    @Test
    void dropOfADatabaseThatStillOwnsATableIsATypedConflict() throws Exception {
        metadata.createSchema(SESSION, "busy_db", Map.of());
        catalog.createTable(Identifier.create("busy_db", "orders"),
                Schema.newBuilder().column("id", DataTypes.BIGINT()).build(), false);

        assertThatThrownBy(() -> metadata.dropSchema(SESSION, "busy_db"))
                .isInstanceOf(SchemaNotEmptyException.class)
                .hasMessageContaining("busy_db");

        assertThat(metadata.listSchemaNames(SESSION)).contains("busy_db");
        assertThat(metadata.listTables(SESSION, Optional.of("busy_db")))
                .containsExactly(new org.pangrova.connector.api.metadata.table.SchemaTableName("busy_db", "orders"));
    }

    @Test
    void dropOfAnAbsentDatabaseIsTyped() {
        assertThatThrownBy(() -> metadata.dropSchema(SESSION, "absent_db"))
                .isInstanceOf(SchemaNotFoundException.class)
                .hasMessageContaining("absent_db");
    }

    @Test
    void schemaPropertiesOfAnAbsentDatabaseIsTyped() {
        assertThatThrownBy(() -> metadata.schemaProperties(SESSION, "absent_db"))
                .isInstanceOf(SchemaNotFoundException.class)
                .hasMessageContaining("absent_db");
    }

    @Test
    void alterSchemaPropertiesOfAnAbsentDatabaseIsTyped() {
        assertThatThrownBy(() -> metadata.alterSchemaProperties(SESSION, "absent_db",
                Map.of("owner", "analytics"), List.of()))
                .isInstanceOf(SchemaNotFoundException.class);
    }

    @Test
    void alterSchemaPropertiesIsUnsupportedByACatalogThatCannotAlterDatabases() {
        metadata.createSchema(SESSION, "alter_db", Map.of());

        assertThatThrownBy(() -> metadata.alterSchemaProperties(SESSION, "alter_db",
                Map.of("owner", "analytics"), List.of()))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void contradictoryUpdateAndRemovalIsRejected() {
        metadata.createSchema(SESSION, "conflict_db", Map.of());

        assertThatThrownBy(() -> metadata.alterSchemaProperties(SESSION, "conflict_db",
                Map.of("owner", "analytics"), List.of("owner")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("owner");
    }
}
