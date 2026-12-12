package org.pangrova.connector.iceberg;

import org.apache.iceberg.CachingCatalog;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.exception.ConnectorException;
import org.pangrova.connector.api.exception.SchemaAlreadyExistsException;
import org.pangrova.connector.api.exception.SchemaNotEmptyException;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.SchemaPropertyMutation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.common.enums.PangrovaErrorCode;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Schema-level SPI behaviour of the Iceberg connector against real Iceberg catalogs.
 *
 * <p>Uses the SDK {@link InMemoryCatalog} for namespaces that persist properties, the SDK
 * {@link CachingCatalog} for a real catalog that does not implement {@code SupportsNamespaces},
 * and a real {@code HadoopCatalog} for a catalog that cannot persist namespace properties.</p>
 */
class IcebergSchemaLifecycleTest {

    private static final ConnectorSession SESSION = new ConnectorSession() {
        @Override
        public Optional<org.pangrova.connector.api.query.ConnectorQueryAuthority> getQueryAuthority() {
            return Optional.empty();
        }

        @Override public String getUser() { return "test"; }
        @Override public Optional<String> getCatalog() { return Optional.of("schema_lifecycle"); }
        @Override public Optional<String> getSchema() { return Optional.empty(); }
        @Override public Map<String, String> getProperties() { return Map.of(); }
    };

    private static final Schema TEST_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()));

    private InMemoryCatalog catalog;
    private IcebergMetadata metadata;

    @BeforeEach
    void setUp() {
        catalog = new InMemoryCatalog();
        catalog.initialize("schema_lifecycle", Map.of("warehouse", "memory://schema-lifecycle"));
        metadata = new IcebergMetadata(catalog, "schema_lifecycle");
    }

    @Test
    void createWithPropertiesReadsThemBackThroughSchemaProperties() {
        metadata.createSchema(SESSION, "sales", Map.of("owner", "analytics", "retention", "30d"));

        assertThat(metadata.schemaProperties(SESSION, "sales"))
                .contains(Map.of("owner", "analytics", "retention", "30d"));
    }

    @Test
    void createWithoutPropertiesPublishesAnEmptyPropertySet() {
        metadata.createSchema(SESSION, "empty_props", Map.of());

        assertThat(metadata.schemaProperties(SESSION, "empty_props")).contains(Map.of());
    }

    @Test
    void duplicateCreateReportsSchemaAlreadyExists() {
        metadata.createSchema(SESSION, "sales", Map.of());

        assertThatThrownBy(() -> metadata.createSchema(SESSION, "sales", Map.of()))
                .isInstanceOf(SchemaAlreadyExistsException.class)
                .hasMessageContaining("sales");
    }

    @Test
    void dropOfAnEmptySchemaRemovesIt() {
        metadata.createSchema(SESSION, "sales", Map.of());

        metadata.dropSchema(SESSION, "sales");

        assertThat(catalog.namespaceExists(Namespace.of("sales"))).isFalse();
    }

    @Test
    void dropOfASchemaThatStillOwnsATableReportsSchemaNotEmpty() {
        metadata.createSchema(SESSION, "sales", Map.of());
        catalog.createTable(TableIdentifier.of("sales", "orders"), TEST_SCHEMA);

        assertThatThrownBy(() -> metadata.dropSchema(SESSION, "sales"))
                .isInstanceOf(SchemaNotEmptyException.class)
                .hasMessageContaining("sales");
        assertThat(catalog.namespaceExists(Namespace.of("sales"))).isTrue();
    }

    @Test
    void dropOfAnAbsentSchemaReportsSchemaNotFound() {
        assertThatThrownBy(() -> metadata.dropSchema(SESSION, "absent"))
                .isInstanceOf(SchemaNotFoundException.class)
                .hasMessageContaining("absent");
    }

    @Test
    void schemaPropertiesOfAnAbsentSchemaReportsSchemaNotFound() {
        assertThatThrownBy(() -> metadata.schemaProperties(SESSION, "absent"))
                .isInstanceOf(SchemaNotFoundException.class)
                .hasMessageContaining("absent");
    }

    @Test
    void alterSchemaPropertiesUpdatesRemovesAndReportsMissingRemovals() {
        metadata.createSchema(SESSION, "sales", Map.of("owner", "analytics", "retention", "30d"));

        SchemaPropertyMutation mutation = metadata.alterSchemaProperties(SESSION, "sales",
                Map.of("owner", "finance", "tier", "gold"),
                List.of("retention", "never_declared"));

        assertThat(mutation.updated()).containsExactlyInAnyOrder("owner", "tier");
        assertThat(mutation.removed()).containsExactly("retention");
        assertThat(mutation.missing()).containsExactly("never_declared");
        assertThat(metadata.schemaProperties(SESSION, "sales"))
                .contains(Map.of("owner", "finance", "tier", "gold"));
    }

    @Test
    void alterSchemaPropertiesOfAnAbsentSchemaReportsSchemaNotFound() {
        assertThatThrownBy(() -> metadata.alterSchemaProperties(
                SESSION, "absent", Map.of("owner", "finance"), List.of()))
                .isInstanceOf(SchemaNotFoundException.class)
                .hasMessageContaining("absent");
    }

    @Test
    void catalogWithoutNamespaceSupportFailsClosedInsteadOfSilentlySucceeding() {
        Catalog withoutNamespaces = CachingCatalog.wrap(catalog);
        assertThat(withoutNamespaces).isNotInstanceOf(org.apache.iceberg.catalog.SupportsNamespaces.class);
        IcebergMetadata unsupported = new IcebergMetadata(withoutNamespaces, "schema_lifecycle");

        assertThatThrownBy(() -> unsupported.createSchema(SESSION, "sales", Map.of()))
                .isInstanceOfSatisfying(ConnectorException.class, failure -> assertThat(failure.getErrorCode())
                        .isEqualTo(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION));
        assertThatThrownBy(() -> unsupported.dropSchema(SESSION, "sales"))
                .isInstanceOfSatisfying(ConnectorException.class, failure -> assertThat(failure.getErrorCode())
                        .isEqualTo(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION));
        assertThatThrownBy(() -> unsupported.schemaProperties(SESSION, "sales"))
                .isInstanceOfSatisfying(ConnectorException.class, failure -> assertThat(failure.getErrorCode())
                        .isEqualTo(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION));
        assertThatThrownBy(() -> unsupported.alterSchemaProperties(SESSION, "sales", Map.of(), List.of()))
                .isInstanceOfSatisfying(ConnectorException.class, failure -> assertThat(failure.getErrorCode())
                        .isEqualTo(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION));
    }

    @Test
    void readMetadataViewRefusesCreationAndStillProvesAbsence() {
        IcebergReadMetadata readView = new IcebergReadMetadata(catalog, "schema_lifecycle",
                IcebergMetadata.DEFAULT_PIN_TTL_MS, Set.of(), false, IcebergAcceptedReads.NONE) { };
        metadata.createSchema(SESSION, "sales", Map.of("owner", "analytics"));

        assertThatThrownBy(() -> readView.createSchema(SESSION, "other", Map.of()))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(readView.schemaProperties(SESSION, "sales")).contains(Map.of("owner", "analytics"));
        assertThatThrownBy(() -> readView.schemaProperties(SESSION, "absent"))
                .isInstanceOf(SchemaNotFoundException.class);
    }

    @Test
    void catalogThatCannotPersistPropertiesRejectsANonEmptyDeclaration(@TempDir Path warehouse) {
        HadoopTestGuard.assumeHadoopCompatible();
        Catalog hadoop = org.apache.iceberg.CatalogUtil.buildIcebergCatalog("hadoop_schema_lifecycle",
                Map.of("type", "hadoop", "warehouse", warehouse.toString()),
                new org.apache.hadoop.conf.Configuration());
        IcebergMetadata hadoopMetadata = new IcebergMetadata(hadoop, "hadoop_schema_lifecycle");

        assertThatThrownBy(() -> hadoopMetadata.createSchema(SESSION, "sales", Map.of("owner", "analytics")))
                .isInstanceOfSatisfying(ConnectorException.class, failure -> assertThat(failure.getErrorCode())
                        .isEqualTo(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION));
        assertThatThrownBy(() -> hadoopMetadata.schemaProperties(SESSION, "sales"))
                .isInstanceOf(SchemaNotFoundException.class);

        hadoopMetadata.createSchema(SESSION, "sales", Map.of());
        assertThat(hadoopMetadata.schemaProperties(SESSION, "sales")).isPresent();
    }
}
