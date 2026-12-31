package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogState;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogType;
import org.pangrova.metastore.client.CatalogCellVerifier.CatalogUse;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogDraft;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.CatalogProjection;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

class CatalogDraftDigestTest {
    @Test
    void ordinaryDataDraftMatchesCanonicalWireGolden() {
        // Non-native INTERNAL data only; no query, actor, enrollment or signed credential.
        String expected = "cfa5a7b63f273b8af2a4ebac251655bc6c9a6bccb51551ec5dd221a4f975bbce";
        assertEquals(expected, SourceCatalogIntentCodec.originalDraftDigest(draft(1, 7, "33")));
        assertEquals(expected, SourceCatalogIntentCodec.originalDraftDigest(draft(1, 7, "33")));
        assertNotEquals(expected, SourceCatalogIntentCodec.originalDraftDigest(draft(2, 7, "33")));
        assertNotEquals(expected, SourceCatalogIntentCodec.originalDraftDigest(draft(1, 8, "33")));
        assertNotEquals(expected, SourceCatalogIntentCodec.originalDraftDigest(draft(1, 7, "34")));
    }

    private static CatalogDraft draft(long revision, long bytes, String configuration) {
        var projection = new CatalogProjection("sample", "misc", "fixture", CatalogType.INTERNAL,
                CatalogState.CREATING, CatalogUse.SERVING, revision, List.of(), Optional.empty(), Optional.empty());
        var target = new TransferTarget(StorageType.S3, "11".repeat(32), "fixture.txt", bytes, "22".repeat(32));
        return new CatalogDraft(projection, target, configuration.repeat(32));
    }
}
