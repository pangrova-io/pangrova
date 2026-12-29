package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.CatalogExportBuildStore;
import org.pangrova.ai.control.feature.FeatureCatalogStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;

import java.util.ArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoordinatorDataCatalogTest {
    @Test
    void publishesOnlyOneSelectedCatalogComposition() {
        var catalog = new CoordinatorDataCatalog();
        var stores = stores();
        assertThat(catalog.stores()).isNull();
        assertThatThrownBy(() -> catalog.publish(null))
                .isInstanceOf(NullPointerException.class).hasMessage("dataCatalogStores");
        assertThat(catalog.stores()).isNull();
        catalog.publish(stores);
        assertThat(catalog.stores()).isSameAs(stores);
        assertThat(catalog.stores().features()).isSameAs(stores.features());
        assertThat(catalog.stores().catalogExports()).isSameAs(stores.catalogExports());
        assertThatThrownBy(() -> catalog.publish(stores()))
                .isInstanceOf(IllegalStateException.class);
        assertThat(catalog.stores()).isSameAs(stores);
    }

    @Test
    void concurrentReadersReuseTheOnlyPublishedCatalog() throws Exception {
        var catalog = new CoordinatorDataCatalog();
        var stores = stores();
        var readers = Executors.newFixedThreadPool(4);
        var ready = new CountDownLatch(4);
        var release = new CountDownLatch(1);
        var results = new ArrayList<Future<CoordinatorDataCatalog.Stores>>();
        try {
            for (int i = 0; i < 4; i++) {
                results.add(readers.submit(() -> {
                    ready.countDown();
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("Catalog publication not released");
                    }
                    assertThat(catalog.stores()).isSameAs(stores);
                    return catalog.stores();
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            catalog.publish(stores);
            release.countDown();
            var first = results.get(0).get(5, TimeUnit.SECONDS);
            for (var result : results) {
                assertThat(result.get(5, TimeUnit.SECONDS)).isSameAs(first);
            }
            assertThat(first.features()).isSameAs(stores.features());
            assertThat(first.catalogExports()).isSameAs(stores.catalogExports());
            assertThat(first.trainingDatasets()).isSameAs(stores.trainingDatasets());
        } finally {
            release.countDown();
            readers.shutdownNow();
            assertThat(readers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void publicationNeedsTheOriginalDatasetLifecycleAtInstallation() {
        var selected = stores();
        assertThatThrownBy(() -> new CoordinatorDataCatalog.Stores(selected.features(), selected.catalogExports(), null))
                .isInstanceOf(NullPointerException.class).hasMessage("trainingDatasets");
    }

    private static CoordinatorDataCatalog.Stores stores() {
        return new CoordinatorDataCatalog.Stores(unopened(FeatureCatalogStore.class),
                unopened(CatalogExportBuildStore.class), unopened(TrainingDatasetLifecycleStore.class));
    }

    private static <T> T unopened(Class<T> type) {
        return type.cast(java.lang.reflect.Proxy.newProxyInstance(type.getClassLoader(),
                new Class<?>[] {type}, (proxy, method, args) -> {
                    throw new AssertionError("Installing a catalog cannot call " + method.getName());
                }));
    }
}
