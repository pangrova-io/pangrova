package org.pangrova.protocol.descriptor;

import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.IndexDefinitionObservation;
import org.pangrova.protocol.meta.v1.ManagedIcebergNamespaceNames;
import org.pangrova.protocol.meta.v1.ManagedIcebergTableNames;
import org.pangrova.protocol.meta.v1.SourceCatalogAclCatalog;
import org.pangrova.protocol.meta.v1.SourceCatalogAclObservation;
import org.pangrova.protocol.meta.v1.WorkerRegistration;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;
import org.pangrova.protocol.meta.v1.WorkerStagePreparation;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class MetaGeneratedSerializationTest {
    @Test
    void registrationSerializesRepeatedLocalityThroughProtobufPayload() throws Exception {
        WorkerRegistration original = WorkerRegistration.newBuilder()
                .addDataLocality("zone-a")
                .addDataLocality("zone-β")
                .build();
        verifyRoundTrip(original, WorkerRegistration.class);
    }

    @Test
    void stageSerializesRepeatedMimeTypesThroughProtobufPayload() throws Exception {
        WorkerStagePreparation original = WorkerStagePreparation.newBuilder()
                .addAllowedMimeTypes("image/png")
                .addAllowedMimeTypes("application/octet-stream")
                .build();
        verifyRoundTrip(original, WorkerStagePreparation.class);
    }

    @Test
    void managedNamesSerializeOrderedUtf8ThroughProtobufPayload() throws Exception {
        verifyRoundTrip(ManagedIcebergNamespaceNames.newBuilder().setAuthorizationRevision(3)
                .addNames("sales").addNames("分析").build(), ManagedIcebergNamespaceNames.class);
        verifyRoundTrip(ManagedIcebergTableNames.newBuilder().setAuthorizationRevision(3)
                .setNamespace("sales").addNames("orders").addNames("订单").build(), ManagedIcebergTableNames.class);
    }

    @Test
    void indexDefinitionSerializesOrderedColumnsThroughProtobufPayload() throws Exception {
        List<String> columns = List.of("vector_z", "分析", "vector_a");
        IndexDefinitionObservation original = IndexDefinitionObservation.newBuilder()
                .setName("index_example")
                .addAllColumns(columns)
                .build();
        assertEquals(columns, original.getColumnsList());
        IndexDefinitionObservation parsed = IndexDefinitionObservation.parseFrom(original.toByteArray());
        assertEquals(columns, parsed.getColumnsList());
        verifyRoundTrip(original, IndexDefinitionObservation.class);
    }

    @Test
    void aclCatalogSerializesAllowedTenantsThroughProtobufPayload() throws Exception {
        SourceCatalogAclCatalog original = SourceCatalogAclCatalog.newBuilder()
                .addAllowedTenants("tenant-a")
                .addAllowedTenants("tenant-β")
                .build();
        verifyRoundTrip(original, SourceCatalogAclCatalog.class);
    }

    @Test
    void aclObservationSerializesRepeatedVisibilityAndRolesThroughProtobufPayload() throws Exception {
        SourceCatalogAclObservation original = SourceCatalogAclObservation.newBuilder()
                .addAllowedCatalogs("catalog-a")
                .addAllowedCatalogs("catalog-β")
                .addAllowedSchemas("schema-a")
                .addAllowedSchemas("schema-β")
                .addDirectRoles("role-a")
                .addDirectRoles("role-β")
                .build();
        verifyRoundTrip(original, SourceCatalogAclObservation.class);
    }

    @Test
    void softTelemetrySerializesCachedFilePathsThroughProtobufPayload() throws Exception {
        WorkerSoftTelemetry original = WorkerSoftTelemetry.newBuilder()
                .addCachedFilePaths("/cache/a.parquet")
                .addCachedFilePaths("/cache/β.parquet")
                .build();
        verifyRoundTrip(original, WorkerSoftTelemetry.class);
    }

    private static <T extends Message> void verifyRoundTrip(T original, Class<T> type) throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var output = new ObjectOutputStream(bytes)) {
            output.writeObject(original);
        }
        byte[] encoded = bytes.toByteArray();
        assertFalse(new String(encoded, StandardCharsets.ISO_8859_1)
                .contains("com.google.protobuf.LazyStringArrayList"));
        try (var input = new ObjectInputStream(new ByteArrayInputStream(encoded))) {
            T restored = type.cast(input.readObject());
            assertEquals(original, restored);
            assertArrayEquals(original.toByteArray(), restored.toByteArray());
        }
    }
}
