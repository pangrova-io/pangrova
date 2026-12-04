package org.pangrova.connector.lance;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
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
    private LanceMetadata metadata;
    private ConnectorSession session;

    @BeforeEach void setUp() {
        catalog = "schema_" + UUID.randomUUID();
        var fixture = new LanceManagedSourceFixture(catalog, warehouse);
        metadata = new LanceMetadata(catalog, warehouse.toString(), fixture::store, Optional.empty());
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
    void dropAndPropertyMutationStayExplicitlyUnsupported() {
        metadata.createSchema(session, "db", Map.of());
        assertThatThrownBy(() -> metadata.dropSchema(session, "db"))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("dropSchema not supported");
        assertThatThrownBy(() -> metadata.alterSchemaProperties(session, "db", Map.of("owner", "analytics"), List.of()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("alterSchemaProperties not supported");
        assertThat(metadata.listSchemaNames(session)).containsExactly("db");
        assertThat(metadata.schemaProperties(session, "db")).isEmpty();
    }
}
