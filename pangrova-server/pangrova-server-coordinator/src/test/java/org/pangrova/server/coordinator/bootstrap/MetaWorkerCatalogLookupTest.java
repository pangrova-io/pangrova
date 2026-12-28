package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class MetaWorkerCatalogLookupTest {
    @Test
    void requiresSingleUnresolvedReferencesForAllS3Credentials() {
        String prefix = "native.storage.s3.";
        var original = Map.of("type", "meta", "warehouse", "s3://bucket/warehouse",
                prefix + "endpoint", "http://localhost:9000", prefix + "region", "us-east-1",
                prefix + "tls-enabled", "false", prefix + "path-style-access", "true",
                prefix + "access-key", "${ENV:ACCESS}", prefix + "secret-key", "${ENV:PRIVATE}",
                prefix + "security-token", "${ENV:TOKEN}");
        assertThat(MetaWorkerCatalogLookup.referencesOnly(descriptor(original))).isTrue();
        for (var key : Set.of("access-key", "secret-key", "security-token")) {
            var changed = new HashMap<>(original);
            for (var invalid : Set.of("literal", "${ENV:KEY}suffix", "${ENV:A}${ENV:B}", "${ENV:}")) {
                changed.put(prefix + key, invalid);
                assertThat(MetaWorkerCatalogLookup.referencesOnly(descriptor(changed))).isFalse();
            }
            changed.remove(prefix + key);
            assertThat(MetaWorkerCatalogLookup.referencesOnly(descriptor(changed)))
                    .isEqualTo(key.equals("security-token"));
        }
    }

    private CatalogDescriptor descriptor(Map<String, String> properties) {
        return new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                properties, "", Set.of("tenant"), "inc", 1);
    }
}
