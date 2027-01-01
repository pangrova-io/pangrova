package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.LanceNamespaceClient.Binding;
import org.pangrova.metastore.client.LanceNamespaceClient.Intent;
import org.pangrova.metastore.client.LanceNamespaceClient.Observed;
import org.pangrova.protocol.meta.v1.ReadLanceNamespaceRequest.Purpose;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class LanceTableRetirementTest {
    private static ByteString bytes(String value, int count) {
        return ByteString.copyFrom(HexFormat.of().parseHex(value.repeat(count)));
    }

    private static Intent drop(Purpose purpose, Binding table) {
        var anchor = new ExecutionAnchor("lance-drop", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200));
        var owner = new SourceCatalogIntentCodec.DdlOwner(anchor, "19".repeat(32), 1);
        var name = new LanceDeclarationClient.Name("tenant", "writer", 8, "lake", "deployment", 11, "raw", "events");
        return new Intent(owner, "2a".repeat(32), new Observed(name, purpose, 13, true, Optional.of(table)));
    }

    @Test
    void emptySelectionKeepsItsZeroVersionPrecondition() {
        var empty = new Binding(bytes("01", 16), bytes("37", 32), 0, ByteString.EMPTY);
        var original = drop(Purpose.DROP_EMPTY_TABLE, empty).statementSha256();
        assertEquals("c1994eff3434730e6d351ea60ff550de44c11eb1e1e165b8deeaa8c9edd4f810", original);
        assertEquals(original, drop(Purpose.DROP_TABLE, empty).statementSha256());
        assertThrows(StatusRuntimeException.class, () -> new Binding(empty.uuid(), empty.declaration(), 0, bytes("38", 32)));
    }

    @Test
    void publishedSelectionBindsUuidAndExactHead() {
        var head = new Binding(bytes("01", 16), bytes("37", 32), 2, bytes("38", 32));
        var original = drop(Purpose.DROP_TABLE, head).statementSha256();
        assertEquals("366f729e48c4bc4555261e154a7adaf272358ead3b4290f86bd633fdefb744e1", original);
        assertThrows(StatusRuntimeException.class, () -> drop(Purpose.DROP_EMPTY_TABLE, head));
        assertThrows(StatusRuntimeException.class, () -> new Binding(head.uuid(), head.declaration(), 2, ByteString.EMPTY));
        assertNotEquals(original, drop(Purpose.DROP_TABLE,
                new Binding(bytes("02", 16), head.declaration(), 2, head.headSha256())).statementSha256());
        assertNotEquals(original, drop(Purpose.DROP_TABLE,
                new Binding(head.uuid(), head.declaration(), 2, bytes("39", 32))).statementSha256());
        assertNotEquals(original, drop(Purpose.DROP_TABLE,
                new Binding(head.uuid(), head.declaration(), 3, head.headSha256())).statementSha256());
    }
}
