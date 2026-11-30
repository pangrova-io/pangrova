package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.persistence.ai.postgresql.controlplane.DataCatalogStores;
import org.postgresql.ds.PGSimpleDataSource;

import java.util.ArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.pangrova.persistence.ai.postgresql.controlplane.AiInfrastructureStores;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoordinatorDataCatalogTest {
    @Test
    void publishesOneCatalogAndRetainsTheSameExplicitCompatibilityView() {
        var catalog = new CoordinatorDataCatalog();
        var source = new PGSimpleDataSource();
        var stores = stores(source);
        assertThat(catalog.stores()).isNull();
        assertThat(catalog.legacyView()).isNull();
        catalog.publish(source, stores);
        assertThat(catalog.stores()).isSameAs(stores);
        var legacy = catalog.legacyView();
        assertThat(legacy.features()).isSameAs(stores.features());
        assertThat(legacy.catalogExports()).isSameAs(stores.catalogExports());
        assertThat(catalog.legacyView()).isSameAs(legacy);
        assertThatThrownBy(() -> catalog.publish(source, stores(source)))
                .isInstanceOf(IllegalStateException.class);
        assertThat(catalog.stores()).isSameAs(stores);
        assertThat(catalog.legacyView()).isSameAs(legacy);
    }

    @Test
    void concurrentLegacyReadersReuseThePublishedCatalogAndOneCompatibilityView() throws Exception {
        var catalog = new CoordinatorDataCatalog();
        var source = new PGSimpleDataSource();
        var stores = stores(source);
        var readers = Executors.newFixedThreadPool(4);
        var ready = new CountDownLatch(4);
        var release = new CountDownLatch(1);
        var results = new ArrayList<Future<AiInfrastructureStores>>();
        try {
            for (int i = 0; i < 4; i++) {
                results.add(readers.submit(() -> {
                    ready.countDown();
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Catalog publication not released");
                    }
                    assertThat(catalog.stores()).isSameAs(stores);
                    return catalog.legacyView();
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            catalog.publish(source, stores);
            release.countDown();
            var first = results.get(0).get(5, TimeUnit.SECONDS);
            for (var result : results) {
                assertThat(result.get(5, TimeUnit.SECONDS)).isSameAs(first);
            }
            assertThat(first.features()).isSameAs(stores.features());
            assertThat(first.catalogExports()).isSameAs(stores.catalogExports());
        } finally {
            release.countDown();
            readers.shutdownNow();
            assertThat(readers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static DataCatalogStores stores(PGSimpleDataSource source) {
        return DataCatalogStores.jdbc(source, (connection, job, dispatch, pages) -> {
            throw new AssertionError("Catalog composition must not submit a job");
        });
    }
}
