package org.pangrova.connector.paimon;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.exception.SchemaNotEmptyException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.session.ConnectorSession;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Proves schema property publication and mutation against a real Paimon JDBC catalog.
 *
 * <p>The Paimon filesystem catalog discards database properties, so only a catalog that stores them
 * can prove this contract. A disposable PostgreSQL instance backs the official Paimon JDBC catalog;
 * no mock and no fake SDK is involved.</p>
 */
@Tag("integration")
class PaimonSchemaPropertyLifecycleIntegrationTest {

    @TempDir
    static Path warehouse;

    private static PostgreSQLContainer postgres;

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

    @BeforeAll
    static void startCatalogStore() {
        postgres = new PostgreSQLContainer("postgres:16-alpine");
        postgres.start();
    }

    @AfterAll
    static void stopCatalogStore() {
        if (postgres != null) {
            postgres.stop();
        }
    }

    @BeforeEach
    void setUp() {
        Options options = new Options();
        options.setString("warehouse", warehouse.toUri().toString());
        options.setString("metastore", "jdbc");
        options.setString("uri", postgres.getJdbcUrl());
        options.setString("jdbc.user", postgres.getUsername());
        options.setString("jdbc.password", postgres.getPassword());
        catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        metadata = new PaimonMetadata(catalog, "test_catalog", new PaimonSplitRegistry());
    }

    @Test
    void declaredPropertiesArePublishedAndReadBack() {
        Map<String, String> declared = Map.of("owner", "analytics", "comment", "sales");

        metadata.createSchema(SESSION, "props_db", declared);

        assertThat(metadata.schemaProperties(SESSION, "props_db")).isPresent();
        assertThat(metadata.schemaProperties(SESSION, "props_db").orElseThrow()).containsAllEntriesOf(declared);
    }

    @Test
    void duplicateCreateIsATypedConflict() {
        metadata.createSchema(SESSION, "dup_db", Map.of("owner", "analytics"));

        assertThatThrownBy(() -> metadata.createSchema(SESSION, "dup_db", Map.of("owner", "analytics")))
                .isInstanceOf(SchemaAlreadyExistsException.class)
                .hasMessageContaining("dup_db");
    }

    @Test
    void alterSchemaPropertiesUpdatesRemovesAndReportsMissing() {
        metadata.createSchema(SESSION, "alter_db", Map.of("owner", "analytics", "comment", "sales"));

        var mutation = metadata.alterSchemaProperties(SESSION, "alter_db",
                Map.of("owner", "finance", "region", "eu"), List.of("comment", "absent_key"));

        assertThat(mutation.updated()).containsExactlyInAnyOrder("owner", "region");
        assertThat(mutation.removed()).containsExactly("comment");
        assertThat(mutation.missing()).containsExactly("absent_key");
        assertThat(metadata.schemaProperties(SESSION, "alter_db").orElseThrow())
                .containsEntry("owner", "finance")
                .containsEntry("region", "eu")
                .doesNotContainKey("comment");
    }

    @Test
    void alterSchemaPropertiesReportsNoChangeWhenNothingDiffers() {
        metadata.createSchema(SESSION, "noop_db", Map.of("owner", "analytics"));

        var mutation = metadata.alterSchemaProperties(SESSION, "noop_db",
                Map.of("owner", "analytics"), List.of("absent_key"));

        assertThat(mutation.updated()).isEmpty();
        assertThat(mutation.removed()).isEmpty();
        assertThat(mutation.missing()).containsExactly("absent_key");
        assertThat(metadata.schemaProperties(SESSION, "noop_db").orElseThrow())
                .containsEntry("owner", "analytics");
    }

    @Test
    void alterSchemaPropertiesOfAnAbsentDatabaseIsTyped() {
        assertThatThrownBy(() -> metadata.alterSchemaProperties(SESSION, "absent_db",
                Map.of("owner", "analytics"), List.of()))
                .isInstanceOf(SchemaNotFoundException.class)
                .hasMessageContaining("absent_db");
    }

    @Test
    void dropRemovesAnEmptyDatabaseThatPublishedProperties() {
        metadata.createSchema(SESSION, "drop_db", Map.of("owner", "analytics"));

        metadata.dropSchema(SESSION, "drop_db");

        assertThat(metadata.listSchemaNames(SESSION)).doesNotContain("drop_db");
        assertThatThrownBy(() -> metadata.schemaProperties(SESSION, "drop_db"))
                .isInstanceOf(SchemaNotFoundException.class);
    }

    @Test
    void dropOfADatabaseThatStillOwnsATableIsATypedConflict() throws Exception {
        metadata.createSchema(SESSION, "busy_db", Map.of("owner", "analytics"));
        catalog.createTable(Identifier.create("busy_db", "orders"),
                Schema.newBuilder().column("id", DataTypes.BIGINT()).build(), false);

        assertThatThrownBy(() -> metadata.dropSchema(SESSION, "busy_db"))
                .isInstanceOf(SchemaNotEmptyException.class)
                .hasMessageContaining("busy_db");

        assertThat(metadata.listSchemaNames(SESSION)).contains("busy_db");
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
}
