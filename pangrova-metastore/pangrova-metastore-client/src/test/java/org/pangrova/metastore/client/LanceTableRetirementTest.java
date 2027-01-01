package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.LanceNamespaceClient.Binding;
import org.pangrova.metastore.client.LanceNamespaceClient.Intent;
import org.pangrova.metastore.client.LanceNamespaceClient.Observed;
import org.pangrova.protocol.meta.v1.LanceDeclarationObservation;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadLanceDeclarationRequest;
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
        return change(purpose, table, Optional.empty());
    }

    private static Intent change(Purpose purpose, Binding table, Optional<TableRenameTarget> destination) {
        var anchor = new ExecutionAnchor("lance-drop", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200));
        var owner = new SourceCatalogIntentCodec.DdlOwner(anchor, "19".repeat(32), 1);
        var name = new LanceDeclarationClient.Name("tenant", "writer", 8, "lake", "deployment", 11, "raw", "events");
        return new Intent(owner, "2a".repeat(32), new Observed(name, purpose, 13, true, Optional.of(table)), destination);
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

    @Test
    void renameCannotSubstituteAnotherDestinationOrUseTheDropRead() {
        var target = Optional.of(new TableRenameTarget("raw", "new_name"));
        var empty = new Binding(bytes("01", 16), bytes("37", 32), 0, ByteString.EMPTY);
        assertEquals("b9300959802c3e03ee6e2ef70870cbcfb7c43737831487e81770f348cce580b1",
                change(Purpose.RENAME_TABLE, empty, target).statementSha256());
        var head = new Binding(empty.uuid(), empty.declaration(), 2, bytes("38", 32));
        var original = change(Purpose.RENAME_TABLE, head, target).statementSha256();
        assertEquals("4d6819328a64f457e40e9f1c81763b3f114e47fd26348951eb6595e5f1f21475", original);
        assertNotEquals(original, change(Purpose.RENAME_TABLE, head,
                Optional.of(new TableRenameTarget("raw", "another"))).statementSha256());
        assertThrows(StatusRuntimeException.class, () -> change(Purpose.DROP_TABLE, head, target));
        assertThrows(StatusRuntimeException.class, () -> drop(Purpose.RENAME_TABLE, head));
    }

    @Test
    void aVisibleNameMustResolveToTheSamePhysicalDeclarationAndBindingRevision() {
        var name = LanceDeclarationObservation.NameBinding.newBuilder()
                .setOriginalTable("events").setCurrentTable("new_name").setTableUuid(bytes("01", 16))
                .setAppliedRevision(19).setDeclarationSha256(bytes("37", 32)).build();
        var row = LanceDeclarationObservation.newBuilder().setNameBinding(name)
                .setSelection(ReadLanceDeclarationRequest.newBuilder().setTable("new_name"))
                .setApplied(RaftLogId.newBuilder().setTerm(1).setNodeId(1).setIndex(20))
                .setTableUuid(name.getTableUuid()).setDeclarationSha256(name.getDeclarationSha256())
                .setHeadPayloadSha256(bytes("38", 32)).build();
        var binding = LanceDeclarationClient.scalarBinding(row);
        assertEquals("events", binding.orElseThrow().originalTable());
        var pin = LanceDeclarationClient.scalarDeclarationDigest(row, binding);
        assertEquals("6cf00209146d0f76b8b649dd50ba23cf43a5bde51680320154192d5971e1050c",
                HexFormat.of().formatHex(pin.toByteArray()));
        var again = row.toBuilder().setNameBinding(name.toBuilder().setAppliedRevision(20)).build();
        assertNotEquals(pin, LanceDeclarationClient.scalarDeclarationDigest(again, LanceDeclarationClient.scalarBinding(again)));
        assertThrows(StatusRuntimeException.class, () -> LanceDeclarationClient.scalarBinding(
                row.toBuilder().setNameBinding(name.toBuilder().setAppliedRevision(21)).build()));
        assertThrows(StatusRuntimeException.class, () -> LanceDeclarationClient.scalarBinding(
                row.toBuilder().setTableUuid(bytes("02", 16)).build()));
        assertThrows(StatusRuntimeException.class, () -> LanceDeclarationClient.scalarBinding(
                row.toBuilder().setDeclarationSha256(bytes("39", 32)).build()));
        assertThrows(StatusRuntimeException.class, () -> LanceDeclarationClient.scalarBinding(
                row.toBuilder().setNameBinding(name.toBuilder().setCurrentTable("unrelated")).build()));
    }
}
