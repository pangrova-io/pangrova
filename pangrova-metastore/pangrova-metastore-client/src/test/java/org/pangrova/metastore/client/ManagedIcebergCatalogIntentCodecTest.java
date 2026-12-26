package org.pangrova.metastore.client;

import org.junit.jupiter.api.Test;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.AlterNamespace;
import org.pangrova.metastore.client.ManagedIcebergCatalogIntentCodec.CreateNamespace;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class ManagedIcebergCatalogIntentCodecTest {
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
