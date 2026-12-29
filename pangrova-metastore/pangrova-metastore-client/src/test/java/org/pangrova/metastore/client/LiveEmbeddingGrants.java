package org.pangrova.metastore.client;

import org.pangrova.metastore.client.SourceBootstrapCodec.Row;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/** Imports the Rust-verified model grants into the initial signed roster for the embedding host. */
final class LiveEmbeddingGrants {
    private LiveEmbeddingGrants() {}

    static List<Row> signedRows() throws IOException {
        var base = LiveManagedIcebergCatalog.emptyCatalogRows();
        var rows = new ArrayList<>(base);
        try (var fixture = LiveEmbeddingGrants.class.getResourceAsStream("/bootstrap/embedding-model.hex")) {
            assertNotNull(fixture);
            var grants = new String(fixture.readAllBytes(), StandardCharsets.US_ASCII).lines().toList();
            assertEquals(3, grants.size());
            for (var line : grants) {
                var pair = line.split(" ");
                assertEquals(2, pair.length);
                byte[] key = HexFormat.of().parseHex(pair[0]);
                rows.removeIf(existing -> Arrays.equals(existing.relativeKey(), key));
                rows.add(new Row(key, HexFormat.of().parseHex(pair[1]), 1, false));
            }
        }
        // Two new grant-child rows and one replacement of the ddl role's original grant list.
        assertEquals(base.size() + 2, rows.size());
        return List.copyOf(rows);
    }
}
