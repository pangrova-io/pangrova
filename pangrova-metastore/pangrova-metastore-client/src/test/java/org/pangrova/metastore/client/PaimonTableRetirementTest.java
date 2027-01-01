package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.meta.v1.ReadRoute;

import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PaimonTableRetirementTest {
    private static PaimonTableRetirement drop(UUID id, long revision) {
        var anchor = new ExecutionAnchor("paimon-drop", "coord", "inc", 3,
                Instant.ofEpochSecond(1), Instant.ofEpochSecond(200));
        var owner = new SourceCatalogIntentCodec.DdlOwner(anchor, "19".repeat(32), 1);
        return new PaimonTableRetirement(owner, "2a".repeat(32), "tenant", "writer", 8,
                "lake", "raw", "events", "deployment", 11, id, "37".repeat(32),
                revision, Instant.ofEpochSecond(100));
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
}
