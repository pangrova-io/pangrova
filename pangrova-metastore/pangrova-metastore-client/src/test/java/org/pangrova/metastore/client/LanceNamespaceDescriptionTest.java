package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.LanceNamespaceObservation;
import org.pangrova.protocol.meta.v1.ReadLanceNamespaceRequest;

import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class LanceNamespaceDescriptionTest {
    @Test
    void signedColumnShapeCannotBeUsedAsADropPreconditionOrCombinedWithOne() {
        var columns = ByteString.copyFromUtf8("""
                [{"name":"id","type":"BIGINT","signature":{"base":"BIGINT","parameters":[]}}]
                """.strip());
        var digest = ByteString.copyFrom(HexFormat.of().parseHex(
                "72a8aad8a194912730ba90c4af58e9fe06dec2c05f7f8ae2faf5e0dd79527904"));
        var row = LanceNamespaceObservation.newBuilder().setLive(true).setGeneration(7)
                .setOriginal(ReadLanceNamespaceRequest.newBuilder()
                        .setPurpose(ReadLanceNamespaceRequest.Purpose.DESCRIBE_TABLE))
                .setDescription(LanceNamespaceObservation.Description.newBuilder()
                        .setColumnsJson(columns).setColumnsSha256(digest)).build();
        assertEquals(columns, LanceNamespaceClient.requireDescription(row));
        assertThrows(StatusRuntimeException.class, () -> LanceNamespaceClient.requireDescription(
                row.toBuilder().setLive(false).build()));
        assertThrows(StatusRuntimeException.class, () -> LanceNamespaceClient.requireDescription(
                row.toBuilder().setTable(LanceNamespaceObservation.Table.getDefaultInstance()).build()));
        assertThrows(StatusRuntimeException.class, () -> LanceNamespaceClient.requireDescription(
                row.toBuilder().setDescription(row.getDescription().toBuilder()
                        .setColumnsJson(ByteString.copyFromUtf8("[]"))).build()));
        assertThrows(StatusRuntimeException.class, () -> LanceNamespaceClient.requireDescription(
                row.toBuilder().setOriginal(row.getOriginal().toBuilder()
                        .setPurpose(ReadLanceNamespaceRequest.Purpose.DROP_EMPTY_TABLE)).build()));
    }
}
