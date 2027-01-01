package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaimonTableChangeTest {
    private static PaimonTableChange drop(UUID id, long revision) {
        return drop(id, revision, Optional.empty());
    }

    private static PaimonTableChange drop(UUID id, long revision,
            Optional<PaimonTableChange.PublishedHead> published) {
        return change(id, revision, published, Optional.empty());
    }

    private static PaimonTableChange change(UUID id, long revision,
            Optional<PaimonTableChange.PublishedHead> published, Optional<TableRenameTarget> destination) {
        var anchor = new ExecutionAnchor("paimon-drop", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200));
        var owner = new SourceCatalogIntentCodec.DdlOwner(anchor, "19".repeat(32), 1);
        return new PaimonTableChange(owner, "2a".repeat(32), "tenant", "writer", 8,
                "lake", "raw", "events", "deployment", 11, id, "37".repeat(32),
                revision, published, destination, Instant.ofEpochSecond(100));
    }

    @Test
    void sameOperationCannotBeRedirectedToAReplacementOrAnotherSchemaRevision() {
        var id = UUID.fromString("01010101-0101-0101-0101-010101010101");
        var original = drop(id, 13);
        var route = ReadRoute.getDefaultInstance();
        var request = original.request(route);
        assertEquals("cd5fdad06266012ae189e28a9ae6d440b06848ba812262dc6732a04067aff5e2",
                HexFormat.of().formatHex(request.getOperationId().toByteArray()));
        assertEquals("f3317376bb33288298ef7b7d9b510e3cf0149fca3aab13089f5293fe7544228e", original.statementSha256());
        assertEquals(110, request.getPaimonDropEmpty().getKind());
        var replacement = drop(UUID.fromString("02020202-0202-0202-0202-020202020202"), 13);
        assertEquals(request.getOperationId(), replacement.request(route).getOperationId());
        assertNotEquals(request.getIntentSha256(), replacement.request(route).getIntentSha256());
        assertNotEquals(original.statementSha256(), drop(id, 14).statementSha256());
        assertThrows(IllegalArgumentException.class, () -> drop(new UUID(0, 0), 13));
    }

    @Test
    void publishedDropBindsTheObservedHeadAndCannotUseTheEmptyStatement() {
        var id = UUID.fromString("01010101-0101-0101-0101-010101010101");
        var reference = UUID.fromString("50414e47-524f-8000-8000-000000000003");
        var head = new PaimonTableChange.PublishedHead(17, 2, reference, "38".repeat(32));
        var original = drop(id, 13, Optional.of(head));
        var route = ReadRoute.getDefaultInstance();
        var request = original.request(route);
        assertEquals(111, request.getPaimonDropPublished().getKind());
        assertEquals("0b45e86c2f42eb0701f49e916ad0f34d64951945f437a04c76025510b914bb80",
                HexFormat.of().formatHex(request.getOperationId().toByteArray()));
        assertEquals("0dfed969de7842f7de39c7f727ba372b80bc9771f92191cd36a9752c96a66d4f", original.statementSha256());
        assertNotEquals(drop(id, 13).request(route).getOperationId(), request.getOperationId());
        var replacement = new PaimonTableChange.PublishedHead(18, 3,
                UUID.fromString("50414e47-524f-8000-8000-000000000004"), "39".repeat(32));
        var changed = drop(id, 13, Optional.of(replacement));
        assertEquals(request.getOperationId(), changed.request(route).getOperationId());
        assertNotEquals(request.getIntentSha256(), changed.request(route).getIntentSha256());
        assertNotEquals(original.statementSha256(), changed.statementSha256());
        assertThrows(IllegalArgumentException.class, () -> drop(id, 17, Optional.of(head)));
        assertThrows(IllegalArgumentException.class,
                () -> new PaimonTableChange.PublishedHead(17, 0, reference, "38".repeat(32)));
    }

    @Test
    void renameBindsBothNamesAndTheExactSourceWithoutAcceptingADropReceipt() {
        var id = UUID.fromString("01010101-0101-0101-0101-010101010101");
        var target = Optional.of(new TableRenameTarget("raw", "new_name"));
        var empty = change(id, 13, Optional.empty(), target);
        var route = ReadRoute.getDefaultInstance();
        var request = empty.request(route);
        assertEquals(112, request.getPaimonRename().getKind());
        assertEquals("cab0ec75b82295fb7caed60a83bd3bea96302361d7357bfd950924d388b36828",
                HexFormat.of().formatHex(request.getOperationId().toByteArray()));
        assertEquals("be7ce55aaeb1bdc21cb8ff3d838ce59607ad1f2403ae487d4cc2579379b6db4f", empty.statementSha256());
        var head = Optional.of(new PaimonTableChange.PublishedHead(17, 2,
                UUID.fromString("50414e47-524f-8000-8000-000000000003"), "38".repeat(32)));
        var original = change(id, 13, head, target);
        assertEquals("a03b0ba6ac50a94929ec527afb745033c60ea3368ecab5e1274ce534342418c2", original.statementSha256());
        assertEquals(request.getOperationId(), original.request(route).getOperationId());
        var redirect = change(id, 13, head, Optional.of(new TableRenameTarget("other", "new_name")));
        assertNotEquals(original.statementSha256(), redirect.statementSha256());
        var digest = com.google.protobuf.ByteString.copyFrom(HexFormat.of().parseHex(original.statementSha256()));
        var receipt = SourceAuthorityMutationReceipt.newBuilder().setAppliedRevision(18);
        assertFalse(original.matches(receipt.setPaimonDropPublishedSha256(digest).build()));
        assertTrue(original.matches(receipt.setPaimonRenameSha256(digest).build()));
        assertFalse(original.matches(receipt.setAppliedRevision(17).build()));
        assertThrows(IllegalArgumentException.class, () -> change(id, 13, head,
                Optional.of(new TableRenameTarget("raw", "events"))));
    }
}
