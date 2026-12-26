package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.AlterNamespace;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.CreateNamespace;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class ManagedIcebergCatalogIntentCodecTest {
    @Test
    void unicodeNamespaceMatchesRustIntentDigestAndRejectsLossyInput() {
        var intent = new ManagedIcebergCatalogIntentCodec.Intent("03".repeat(32), "tenant-a", "alice",
                "lake", "inc", 2, new CreateNamespace("雪🌱", Map.of("owner", "数据")));
        var encoded = ManagedIcebergCatalogIntentCodec.original(intent,
                ByteString.copyFromUtf8("catalog-operation"), Instant.ofEpochSecond(15));
        assertEquals("ec41a7311a16756ea17fcf077fabcbfc116aec67f7cba211116a52c69e5fde5e",
                HexFormat.of().formatHex(encoded.intentSha256().toByteArray()));
        String limit = "🌱".repeat(64);
        assertEquals(limit, new CreateNamespace(limit, Map.of()).namespace());
        for (String name : List.of(limit + "a", "*", "\u3000", "\uD800", "a\uDC00", "z\0", "a\u007f")) {
            assertThrows(IllegalArgumentException.class, () -> new CreateNamespace(name, Map.of()));
        }
    }

    @Test
    void namespacePropertiesUseAggregateUtf8BytesBeforeSubmissionAndAfterRead() {
        Map<String, String> values = new HashMap<>();
        for (int i = 0; i < 16; i++) values.put("k" + (i + 10), "雪".repeat(340) + "x");
        assertEquals(values, new CreateNamespace("raw", values).properties());
        assertEquals(values, new ManagedIcebergCatalogAuthorityClient.Namespace("raw", values, 1).properties());
        values.put("k10", "雪".repeat(340) + "xx");
        assertThrows(IllegalArgumentException.class, () -> new CreateNamespace("raw", values));
        assertThrows(IllegalArgumentException.class,
                () -> new ManagedIcebergCatalogAuthorityClient.Namespace("raw", values, 1));
    }

    @Test
    void namespaceActionsValidateAndKeepTheExactPropertySnapshot() {
        var input = new HashMap<>(Map.of("owner", "one"));
        var removals = new ArrayList<>(List.of("obsolete"));
        var create = new CreateNamespace("lake", input);
        var alter = new AlterNamespace("lake", 1, input, removals);
        input.put("owner", "two");
        removals.clear();
        assertEquals(Map.of("owner", "one"), create.properties());
        assertEquals(create.properties(), alter.updates());
        assertEquals(List.of("obsolete"), alter.removals());
        assertThrows(UnsupportedOperationException.class, () -> create.properties().clear());
        assertThrows(UnsupportedOperationException.class, () -> alter.updates().clear());
        assertThrows(UnsupportedOperationException.class, () -> alter.removals().clear());

        var changing = new ArrayList<>(List.of("obsolete")) {
            @Override
            public Object[] toArray() {
                set(0, "x".repeat(257));
                return super.toArray();
            }
        };
        assertThrows(IllegalArgumentException.class, () -> new AlterNamespace("lake", 1, input, changing));
    }
}
