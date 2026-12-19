package org.pangrova.connector.lance;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.exception.SchemaNotEmptyException;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real PostgreSQL authority for the schema-level SPI: Lance states absence and conflict explicitly. */
class LanceSchemaAuthorityTest extends ContainerTestBase {
    @TempDir Path warehouse;
    private String catalog;
    private LanceCatalogStore store;
    private LanceMetadata metadata;
    private ConnectorSession session;

    @BeforeEach void setUp() {
        catalog = "schema_" + UUID.randomUUID();
        var fixture = new LanceManagedSourceFixture(catalog, warehouse);
        store = fixture.store();
        metadata = new LanceMetadata(catalog, warehouse.toString(), () -> store, Optional.empty());
        session = LanceSplitManagerTest.session("tenant-a");
    }

    @Test
    void declaredSchemaPropertiesAreRejectedAndNothingIsCreated() {
        assertThatThrownBy(() -> metadata.createSchema(session, "declared", Map.of("owner", "analytics")))
                .isInstanceOf(ConnectorException.class)
                .hasMessageContaining("rejected")
                .extracting(failure -> ((ConnectorException) failure).getErrorCode())
                .isEqualTo(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION);
        assertThat(metadata.listSchemaNames(session)).doesNotContain("declared");
        assertThatThrownBy(() -> metadata.schemaProperties(session, "declared"))
                .isInstanceOf(SchemaNotFoundException.class);
    }

    @Test
    void emptyPropertyDeclarationCreatesSchemaAndDuplicateIsTypedConflict() {
        metadata.createSchema(session, "db", Map.of());
        assertThat(metadata.listSchemaNames(session)).contains("db");
        assertThatThrownBy(() -> metadata.createSchema(session, "db", Map.of()))
                .isInstanceOf(SchemaAlreadyExistsException.class);
        assertThat(metadata.listSchemaNames(session)).containsExactly("db");
    }

    @Test
    void schemaPropertiesProvesAbsenceAndPublishesNoProperties() {
        assertThatThrownBy(() -> metadata.schemaProperties(session, "absent"))
                .isInstanceOf(SchemaNotFoundException.class);
        metadata.createSchema(session, "db", Map.of());
        assertThat(metadata.schemaProperties(session, "db")).isEmpty();
    }

    @Test
    void exactNameLookupAndRestrictRemoval() {
        metadata.createSchema(session, "Exact", Map.of());
        assertThat(metadata.hasExactSchemaName(session, "Exact")).isTrue();
        assertThat(metadata.hasExactSchemaName(session, "exact")).isFalse();
        assertThat(metadata.hasExactSchemaName(session, "")).isFalse();
        var column = new LanceColumn("id", PangrovaType.BIGINT,
                PangrovaTypeConverter.toType(PangrovaType.BIGINT).getTypeSignature());
        var table = new LanceTableHandle(catalog, "tenant-a", new SchemaTableName("Exact", "data"),
                UUID.randomUUID().toString(), warehouse.resolve("managed.lance").toString(),
                List.of(column), Map.of(), new byte[32], 0, 1, 0);
        store.create(table);
        assertThatThrownBy(() -> metadata.dropSchema(session, "Exact")).isInstanceOf(SchemaNotEmptyException.class);
        assertThat(metadata.getTableHandle(session, table.table())).isEqualTo(table);
        store.drop(table);
        metadata.dropSchema(session, "Exact");
        assertThat(metadata.hasExactSchemaName(session, "Exact")).isFalse();
    }

    @Test
    void emptySchemaRemovalAndPropertyMutationRemainDistinct() {
        metadata.createSchema(session, "db", Map.of());
        metadata.dropSchema(session, "db");
        assertThat(metadata.listSchemaNames(session)).isEmpty();
        assertThatThrownBy(() -> metadata.dropSchema(session, "db")).isInstanceOf(SchemaNotFoundException.class);
        metadata.createSchema(session, "db", Map.of());
        assertThatThrownBy(() -> metadata.alterSchemaProperties(session, "db", Map.of("owner", "analytics"), List.of()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("alterSchemaProperties not supported");
        assertThat(metadata.listSchemaNames(session)).containsExactly("db");
        assertThat(metadata.schemaProperties(session, "db")).isEmpty();
    }
}
