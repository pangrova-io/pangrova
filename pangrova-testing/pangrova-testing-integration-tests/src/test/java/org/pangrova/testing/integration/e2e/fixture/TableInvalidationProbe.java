package org.pangrova.testing.integration.e2e.fixture;

import org.pangrova.coordinator.metadata.MetadataBootstrap;
import org.pangrova.metadata.api.object.QualifiedTableRef;
import org.pangrova.metadata.api.object.TableMetadata;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Exercises the SQL host cache and its revision-scoped entries for an observed table. */
public final class TableInvalidationProbe {
    private TableInvalidationProbe() {}

    public static void verify(MetadataBootstrap metadata, String catalog, String schema, String table) {
        var cache = metadata.metadataCache();
        var registry = metadata.catalogRegistry();
        var descriptor = registry.getCatalogDescriptor(catalog).orElseThrow();
        var revision = descriptor.identity();
        assertThat(registry.findCatalogDescriptorRevision(catalog, revision.incarnationId(), revision.revision()))
                .contains(descriptor);
        var key = new QualifiedTableRef(catalog, schema, table);
        var observation = new TableMetadata(catalog, schema, table, List.of(), Map.of(), List.of(),
                Map.of(), Instant.now(), Instant.now());
        cache.putTable(catalog, schema, table, observation);
        assertThat(cache.getTable(catalog, schema, table)).contains(observation);

        try {
            var original = cache.loadTable(revision, schema, table, () -> observation);
            assertThat(cache.loadTable(revision, schema, table, () -> {
                throw new AssertionError("Current revision should remain cached");
            })).isEqualTo(original);
            metadata.catalogMetadata().invalidateTableCaches(key);
            assertThat(cache.getTable(catalog, schema, table)).isEmpty();
            var loads = new java.util.concurrent.atomic.AtomicInteger();
            cache.loadTable(revision, schema, table, () -> {
                loads.incrementAndGet();
                return observation;
            });
            assertThat(loads.get()).isOne();
        } finally {
            metadata.catalogMetadata().invalidateTableCaches(key);
        }
    }
}
