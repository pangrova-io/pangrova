package org.pangrova.server.coordinator.bootstrap;

import static org.pangrova.metadata.testinfra.TableStoreFixtures.memoryTableStores;

import org.junit.jupiter.api.Test;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.pangrova.persistence.indexing.api.metadata.ScalarIndexBuild;
import org.pangrova.persistence.indexing.api.metadata.ScalarIndexPublication;
import org.pangrova.persistence.indexing.api.metadata.ScalarIndexReader;
import java.util.concurrent.atomic.AtomicBoolean;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.indexing.api.enums.IndexState;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class QueryRoleIndexAccessTest {

    @Test
    void queryOnlyRoleConnectsItsActualIndexStoreToQueryReads() throws Exception {
        var now = Instant.parse("2026-01-01T00:00:00Z");
        var staging = new IndexDescriptor("query-index", "by_value", "c", "s", "t",
                List.of("value"), IndexType.BITMAP, Map.of(), IndexState.BUILDING,
                null, 0, "1", null, now, now, "tenant");
        var published = new ScalarIndexBuild(staging, "builder", 1).prepare("builder", 1,
                new IndexPublicationRequest("query-index", "selected", "a".repeat(64), 0, "1", "BITMAP",
                        IndexGenerationFormat.currentScalar(), 0, now, now), List.of(), 1);
        var store = new ScalarIndexReader(new ScalarIndexReader.Source() {
            @Override
            public List<ScalarIndexPublication> forTable(String tenant, String catalog, String schema, String table) {
                assertThat(List.of(catalog, schema, table)).containsExactly("c", "s", "t");
                return tenant.equals("tenant") ? List.of(published) : List.of();
            }

            @Override
            public Map<String, ScalarIndexPublication> forIndexes(Set<String> ids) {
                throw new AssertionError("Table lookup does not open an artifact");
            }
        });
        var catalogs = new CatalogRegistry(memoryTableStores(),
                new IndexingBootstrapStartOrderingTest.EmptyCatalogDeployments());
        var closed = new AtomicBoolean();
        try (var modules = new ModuleIntegrationBootstrap()) {
            modules.setCatalogRegistry(catalogs);
            modules.startIndexQuery(store, null,
                    job -> { throw new AssertionError("Scalar read does not acquire a Native pin"); },
                    () -> closed.set(true));
            assertThat(modules.getIndexingBootstrap()).isNull();
            var reads = QueryBootstrap.createIndexedReads(modules, catalogs, new org.pangrova.coordinator.indexing.IndexSkipRatioAccumulator());
            assertThat(reads).isNotNull();
            assertThat(reads.isIndexFilteringEnabled()).isTrue();
            assertThat(reads.lookupIndexes("tenant", "c.s.t", "value"))
                    .extracting(IndexDescriptor::indexId).containsExactly("query-index");
            assertThat(reads.lookupIndexes("another-tenant", "c.s.t", "value")).isEmpty();
            // The compiler-side statistics store must resolve on the same role, not only the fetcher.
            assertThat(QueryBootstrap.indexMetadataStore(modules)).isSameAs(store);
        }
        assertThat(closed).isTrue();
    }
}
