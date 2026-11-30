package org.pangrova.connector.lance;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceConnectorFactoryTest {
    private static final Map<String, String> CONFIG = Map.of("warehouse", "s3://warehouse");

    @Test
    void serviceLoaderRegistersFactoryAndWorkerCodecDoesNotOpenCatalogOrPageSink() {
        ConnectorFactory factory = ServiceLoader.load(ConnectorFactory.class).stream()
                .map(ServiceLoader.Provider::get).filter(provider -> provider.getName().equals("lance"))
                .findFirst().orElseThrow();
        var connector = factory.create("lance_catalog", CONFIG, Optional::empty);
        assertThat(connector.getOutputHandleCodec().typeUrl()).contains("connector/lance");
        assertThat(connector.getSplitManager()).isInstanceOf(LanceSplitManager.class);
        assertThatThrownBy(connector::getPageSinkProvider).hasMessageContaining("Native output allocation");
    }

    @Test
    void distinctMetadataViewsDoNotOpenTheCatalogOrRegisterSeparateListeners() {
        var connector = new LanceConnectorFactory().create("lance_catalog", CONFIG, Optional::empty);
        var metadata = connector.getMetadata(LanceSplitManagerTest.session("tenant-a"));
        var received = new java.util.ArrayList<org.pangrova.connector.api.index.CommitEvent>();
        connector.registerCommitListener(received::add);
        assertThat(connector.getMetadata(LanceSplitManagerTest.session("tenant-b"))).isNotSameAs(metadata);
        assertThat(received).isEmpty();
        assertThatThrownBy(() -> connector.registerCommitListener(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("listener");
    }

    @Test
    void createWithoutRealNativeSchemaControlFailsBeforeOpeningCatalog() {
        var connector = new LanceConnectorFactory().create("lance_catalog", CONFIG, Optional::empty);
        var metadata = new ConnectorTableMetadata(new SchemaTableName("db", "new_table"), List.of("id"),
                List.of(new ConnectorTableMetadata.Column("id", PangrovaType.INTEGER)), Map.of());
        assertThatThrownBy(() -> connector.getMetadata(LanceSplitManagerTest.session("tenant-a"))
                .createTable(LanceSplitManagerTest.session("tenant-a"), metadata))
                .hasMessageContaining("Native dataset control port");
    }

    @Test
    void unsupportedMapDeclarationsCannotPublishOrAllocateManagedTables() {
        var connector = new LanceConnectorFactory().create("lance_catalog", CONFIG, Optional::empty);
        var session = LanceSplitManagerTest.session("tenant-a");
        var metadata = connector.getMetadata(session);
        var map = new org.pangrova.types.MapType(org.pangrova.types.primitive.IntegerType.INSTANCE,
                new org.pangrova.types.primitive.VarcharType(20));
        for (org.pangrova.types.Type type : List.of(map, new org.pangrova.types.ArrayType(map),
                new org.pangrova.types.RowType(List.of(new org.pangrova.types.RowField("attributes", map))))) {
            var column = new ConnectorTableMetadata.Column("payload",
                    org.pangrova.types.mapping.PangrovaTypeConverter.toPangrovaType(type),
                    java.util.OptionalInt.empty(), type);
            var declaration = new ConnectorTableMetadata(new SchemaTableName("db", "unsupported"),
                    List.of("payload"), List.of(column), Map.of());
            // No Native control or persistent catalog is available. Rejection
            // therefore occurs before reaching either external operation.
            assertThatThrownBy(() -> metadata.createTable(session, declaration))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("does not support MAP in column payload");
            // Preserve old payload decoding; a metadata-only legacy table may
            // still be inspected or dropped, but cannot start a managed write.
            var legacy = new LanceTableHandle("lance_catalog", "tenant-a", declaration.table(), "legacy",
                    CONFIG.get("warehouse") + "/legacy.lance", List.of(LanceColumn.from(column)),
                    Map.of(), new byte[32], 0, 1, 0);
            assertThatThrownBy(() -> metadata.beginInsert(session, legacy))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("does not support MAP");
            assertThatThrownBy(() -> metadata.beginOverwrite(session, legacy))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("does not support MAP");
        }
    }

    @Test
    void explicitLocationOrExternalDeclarationDoesNotCreateAnEmptyManagedTable() {
        var connector = new LanceConnectorFactory().create("lance_catalog", CONFIG, Optional::empty);
        var session = LanceSplitManagerTest.session("tenant-a");
        var metadata = connector.getMetadata(session);
        for (Map<String, String> properties : List.of(
                Map.of("location", "/existing.lance"),
                Map.of("LOCATION", "s3://external/dataset.lance"),
                Map.of("external", "true"))) {
            var declaration = new ConnectorTableMetadata(new SchemaTableName("db", "existing"),
                    List.of("id"), List.of(new ConnectorTableMetadata.Column("id", PangrovaType.INTEGER)),
                    properties);
            assertThatThrownBy(() -> metadata.createTable(session, declaration))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("external location registration is not supported");
        }
    }

    @Test
    void rejectsUnsupportedWarehouseAndMissingPersistentCatalog() {
        var factory = new LanceConnectorFactory();
        var workerConnector = factory.create("lance_catalog", Map.of("warehouse", "s3://warehouse"), Optional::empty);
        assertThatThrownBy(() -> workerConnector.getMetadata(LanceSplitManagerTest.session("tenant-a"))
                .listSchemaNames(LanceSplitManagerTest.session("tenant-a")))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("owner process");
        assertThatThrownBy(() -> factory.create("lance_catalog", Map.of("jdbc.url", "jdbc:postgresql://127.0.0.1:1/never_opened",
                "warehouse", "s3://warehouse"), Optional::empty)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("shared metadata authority");
        assertThatThrownBy(() -> factory.create("lance_catalog", Map.of("warehouse", "s3://warehouse/path/../other"), Optional::empty))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void localWarehouseRequiresAbsolutePathOrCanonicalFileUriWithoutRewriting() {
        var factory = new LanceConnectorFactory();
        for (String warehouse : List.of("/warehouse/lance", "file:///warehouse/lance")) {
            assertThat(factory.create("lance_catalog", Map.of("warehouse", warehouse), Optional::empty)).isInstanceOf(LanceConnector.class);
        }
        assertThatThrownBy(() -> factory.create("lance_catalog", Map.of("warehouse", "file:/warehouse/lance"), Optional::empty))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("canonical file:///");
        for (String warehouse : List.of("relative/lance", "file://remote/warehouse/lance",
                "/warehouse/%2e%2e/lance", "/warehouse/lance?credential=secret")) {
            assertThatThrownBy(() -> factory.create("lance_catalog", Map.of("warehouse", warehouse), Optional::empty)).isInstanceOf(IllegalArgumentException.class);
        }
    }
}
