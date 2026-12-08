package org.pangrova.connector.lance;

import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.NativeDatasetInputSchema;
import org.pangrova.connector.api.metadata.NativeWriteAllocation;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.write.OriginalArrowInputAllocationCodec;
import org.pangrova.types.RowField;
import org.pangrova.types.RowType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.VarbinaryType;
import org.pangrova.types.primitive.VarcharType;
import org.pangrova.types.primitive.BigIntType;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.lang.reflect.Proxy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceManagedBlobDeclarationTest {
    @Test
    void originalAllocationComesFromPersistedDeclarationAndNativeSchema() throws Exception {
        var row = new RowType(List.of(new RowField("data", VarbinaryType.INSTANCE),
                new RowField("uri", VarcharType.UNBOUNDED)));
        var columns = List.of(
                new LanceColumn("id", PangrovaType.BIGINT, BigIntType.INSTANCE.getTypeSignature()),
                new LanceColumn("payload", PangrovaType.STRUCT, row.getTypeSignature()));
        var properties = Map.of(LanceManagedBlobDeclaration.MANAGED, "true",
                LanceManagedBlobDeclaration.COLUMN, "payload");
        var table = new LanceTableHandle("lance", "tenant", new SchemaTableName("db", "media"),
                "table-id", "s3://warehouse/table.lance", columns, properties, new byte[32], 0, 1, 0);
        // The actual catalog's durable source-table codec retains the complete declaration.
        var durableState = LanceCatalogStore.state(table);
        var encoded = durableState.payload();
        var stored = LanceOutputHandleCodec.MAPPER.readValue(encoded, LanceTableHandle.class);
        assertThat(stored).isEqualTo(table);
        assertThat(LanceManagedBlobDeclaration.column(stored)).isEqualTo("payload");

        var output = new NativeWriteAllocation(table.datasetUri(), NativeWriteOperation.CREATE, 0,
                table.schemaFence(), "write-id", "_pangrova/write-staging/write-id", "generation",
                List.of("id", "payload"));
        var ordinaryFields = List.of(
                new Field("id", FieldType.notNullable(new ArrowType.Int(64, true)), List.of()),
                new Field("payload", FieldType.nullable(new ArrowType.Struct()), List.of(
                        new Field("data", FieldType.nullable(new ArrowType.Binary()), List.of()),
                        new Field("uri", FieldType.nullable(new ArrowType.Utf8()), List.of()))));
        var ordinary = OriginalArrowInputAllocationCodec.freeze(output, new Schema(ordinaryFields),
                1, 8192, 16384, 2);
        var observed = new NativeDatasetInputSchema(table.schemaFence(), ordinary.logicalSchemaIpc());
        var authority = (ManagedSourceCatalog) Proxy.newProxyInstance(
                ManagedSourceCatalog.class.getClassLoader(), new Class<?>[] {ManagedSourceCatalog.class},
                (proxy, method, arguments) -> switch (method.getName()) {
                    case "deployment" -> new SourceCatalogDeployment("lance", "incarnation", 1);
                    case "load" -> Optional.of(durableState);
                    default -> throw new AssertionError("Unexpected metadata operation " + method.getName());
                });
        var nativePort = (NativeDatasetControlPlane) Proxy.newProxyInstance(
                NativeDatasetControlPlane.class.getClassLoader(), new Class<?>[] {NativeDatasetControlPlane.class},
                (proxy, method, arguments) -> {
                    assertThat(method.getName()).isEqualTo("inputSchema");
                    assertThat(arguments[1]).isEqualTo(columns.stream().map(LanceColumn::metadata).toList());
                    return observed;
                });
        var metadata = new LanceMetadata("lance", "s3://warehouse",
                () -> new LanceCatalogStore(authority), Optional.of(nativePort));
        var managed = metadata.originalBlobInputAllocation(session(),
                new LanceOutputHandle(stored, output, "INSERT", null), 1, 8192, 16384, 2);
        assertThatThrownBy(() -> metadata.createTable(session(), new ConnectorTableMetadata(table.table(),
                List.of("id", "payload"), columns.stream().map(LanceColumn::metadata).toList(), properties)))
                .isInstanceOf(UnsupportedOperationException.class);
        var logical = OriginalArrowInputAllocationCodec.openSchema(managed.logicalSchemaIpc());
        assertThat(logical.getFields().get(0)).isEqualTo(ordinaryFields.get(0));
        assertThat(logical.getFields().get(1).getChildren().get(0).getType())
                .isEqualTo(new ArrowType.LargeBinary());
        assertThat(logical.getFields().get(1).getMetadata())
                .containsEntry("ARROW:extension:name", "lance.blob.v2");
        assertThat(logical.getCustomMetadata()).containsEntry("lance.blob.managed", "true");
        assertThat(OriginalArrowInputAllocationCodec.encode(managed).getWriteId()).isEqualTo(output.writeId());
        var privateOutput = new LanceOutputHandle(stored, output, "INSERT", null).withOriginalInput(managed);
        var codec = new LanceOutputHandleCodec();
        var encodedOutput = codec.serialize(privateOutput);
        var decodedOutput = (LanceOutputHandle) codec.deserialize(codec.codecVersion(), encodedOutput);
        assertThat(codec.serialize(decodedOutput)).isEqualTo(encodedOutput);
        assertThat(OriginalArrowInputAllocationCodec.encode(
                decodedOutput.nativeOriginalArrowInputAllocation().orElseThrow()))
                .isEqualTo(OriginalArrowInputAllocationCodec.encode(managed));
        assertThat(LanceManagedBlobDeclaration.declared(Map.of())).isFalse();
    }
    private static ConnectorSession session() {
        return new ConnectorSession() {
            @Override public String getUser() { return "fixture"; }
            @Override public Optional<String> getCatalog() { return Optional.of("lance"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", "tenant"); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() { return Optional.empty(); }
        };
    }
}
