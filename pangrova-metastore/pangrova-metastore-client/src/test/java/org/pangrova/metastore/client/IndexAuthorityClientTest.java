package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.client.IndexAuthorityClient.Definition;
import org.pangrova.metastore.client.IndexAuthorityClient.Directory;
import org.pangrova.metastore.client.IndexAuthorityClient.Intent;
import org.pangrova.metastore.client.IndexAuthorityClient.Scope;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceIndexOutcome;

import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class IndexAuthorityClientTest {
    private static final Instant DEADLINE = Instant.ofEpochSecond(100);
    private static final Scope SCOPE = new Scope("tenant", "alice", 7, "lake", "inc-lake", 12, "sales", "orders");
    private static final UUID TABLE = UUID.fromString("01234567-89ab-cdef-0123-456789abcdef");
    private static final UUID INDEX = UUID.fromString("24242424-2424-2424-2424-242424242424");
    private static final IcebergInputReader.Snapshot HEAD = new IcebergInputReader.Snapshot(5, 6, "26".repeat(32));
    private static final Definition DEF = new Definition("idx", 1, List.of("x"), Map.of("a", "b"), HEAD);

    @Test
    void rollbackHistoryCannotMasqueradeAsTheCurrentGenerationEvenOnTheSameSnapshot() {
        var old = new IndexPublication.Content(INDEX, 1, "11".repeat(32), "22".repeat(32), HEAD, 1,
                "33".repeat(32), List.of());
        var bytes = ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            old.identity(out);
            old.append(out);
        }));
        var at = Instant.ofEpochSecond(7);
        var observed = org.pangrova.protocol.meta.v1.IndexPublicationObservation.newBuilder()
                .setPublicationBody(bytes).setRevision(16)
                .setPublishedAt(org.pangrova.metastore.client.codec.MetaWireCodec.encodeInstant(at));
        var requested = new IndexAuthorityClient.Generation(INDEX, 1);
        var row = new IndexAuthorityClient.Row(INDEX, 2, DEF, Instant.EPOCH, at, Optional.of(17L));
        assertEquals(old, IndexAuthorityClient.publication(List.of(row), requested,
                observed.setActive(false).build(), 19, at).content());
        var mismatched = new IndexAuthorityClient.Row(INDEX, 2, DEF, Instant.EPOCH, at, Optional.of(16L));
        assertThrows(StatusRuntimeException.class, () -> IndexAuthorityClient.publication(List.of(mismatched),
                requested, observed.setActive(true).build(), 19, at));
        var same = new IndexAuthorityClient.Row(INDEX, 1, DEF, Instant.EPOCH, at, Optional.of(16L));
        assertEquals(old, IndexAuthorityClient.publication(List.of(same), requested, observed.build(), 19, at).content());
    }

    @Test
    void scalarMappingsRetainOnlyOneOrderedPhysicalResult() {
        var file = new IndexPublication.Mapping("data/a", "index/a", 3, 16, "aa".repeat(32), "25", 1);
        var value = new IndexPublication.Content(INDEX, 2, "11".repeat(32), "22".repeat(32), HEAD, 1,
                "33".repeat(32), List.of(file));
        var bytes = ByteString.copyFrom(SourceCatalogIntentCodec.encode(out -> {
            value.identity(out);
            value.append(out);
        }));
        assertEquals(value, IndexPublication.decode(bytes));
        assertThrows(StatusRuntimeException.class, () -> IndexPublication.decode(bytes.concat(ByteString.copyFromUtf8("x"))));
        assertThrows(StatusRuntimeException.class, () -> new IndexPublication.Content(INDEX, 2,
                value.source(), value.physical(), HEAD, 1, value.manifest(), List.of(file, file)));
        assertThrows(StatusRuntimeException.class, () -> new IndexPublication.Mapping(
                "data/a", "s3://bucket/index/a", 3, 16, file.checksum(), "25", 1));
    }

    @Test
    void matchesRustDeclarationAndBindsTheSelectedHeadAndRevision() {
        var create = intent(0, Optional.of(DEF));
        assertEquals("434a162960d05cd0c369c63dcb132e1011ef7fbcdcb681e41ff62f92f46d67ae", create.statementSha256());
        var changed = new Definition("idx", 1, List.of("x"), Map.of("a", "b"),
                new IcebergInputReader.Snapshot(5, 6, "11".repeat(32)));
        assertNotEquals(create.statementSha256(), intent(0, Optional.of(changed)).statementSha256());
        assertNotEquals(create.statementSha256(), intent(1, Optional.of(DEF)).statementSha256());
        assertNotEquals(create.statementSha256(), intent(1, Optional.empty()).statementSha256());
    }

    @Test
    void onlyTheMatchingCommittedGenerationCanSettleAnOperation() {
        for (var intent : List.of(intent(0, Optional.of(DEF)), intent(7, Optional.empty()))) {
            var request = IndexAuthorityClient.original(ReadRoute.getDefaultInstance(), intent, DEADLINE);
            assertEquals(54, request.getIndex().getKind());
            var result = SourceIndexOutcome.newBuilder()
                    .setIndexId(ByteString.copyFrom(HexFormat.of().parseHex("24".repeat(16))))
                    .setGeneration(0).setDropped(intent.definition().isEmpty()).build();
            var receipt = SourceAuthorityMutationReceipt.newBuilder().setIndex(result)
                    .setOriginalDeadline(request.getAbsoluteDeadline()).setAppliedRevision(8)
                    .setOperationId(request.getOperationId()).setIntentSha256(request.getIntentSha256()).build();
            assertEquals(INDEX, IndexAuthorityClient.checked(request, intent, receipt).indexId());
            for (var wrong : List.of(receipt.toBuilder().setIndex(result.toBuilder().setGeneration(1)),
                    receipt.toBuilder().setIndex(result.toBuilder().setDropped(!result.getDropped())),
                    receipt.toBuilder().setIndex(result.toBuilder().clearDropped()),
                    receipt.toBuilder().setIndex(result.toBuilder().clearGeneration()),
                    receipt.toBuilder().setIndex(result.toBuilder().clearIndexId()),
                    receipt.toBuilder().setAppliedRevision(intent.directory().revision()),
                    receipt.toBuilder().clearIndex(), receipt.toBuilder().clearOperationId())) {
                assertThrows(StatusRuntimeException.class,
                        () -> IndexAuthorityClient.checked(request, intent, wrong.build()));
            }
        }
    }

    @Test
    void rejectsNonCanonicalColumnsAndUnboundScopes() {
        assertThrows(IllegalArgumentException.class,
                () -> new Definition("idx", 1, List.of("x", "x"), Map.of(), HEAD));
        assertThrows(IllegalArgumentException.class, () -> new Definition("idx", 0, List.of("x"), Map.of(), HEAD));
        assertThrows(IllegalArgumentException.class,
                () -> new Scope("tenant", "alice", 0, "lake", "inc-lake", 12, "sales", "orders"));
    }

    private static Intent intent(long revision, Optional<Definition> definition) {
        var owner = new DdlOwner(new ExecutionAnchor("quality", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200)), "19".repeat(32), 1);
        var directory = new Directory(SCOPE, TABLE, revision, List.of(), DEADLINE, java.util.Optional.empty());
        return new Intent(owner, "21".repeat(32), directory, INDEX, 0, definition);
    }
}
