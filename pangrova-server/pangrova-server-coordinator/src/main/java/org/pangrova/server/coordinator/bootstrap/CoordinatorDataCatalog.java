package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.ai.control.feature.CatalogExportBuildStore;
import org.pangrova.ai.control.feature.FeatureCatalogStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;

import javax.annotation.concurrent.GuardedBy;
import java.util.Objects;

/** Publishes the one selected data catalog composition exactly once. */
@ThreadSafe
final class CoordinatorDataCatalog {
    /** Definition, export and read ownership are installed together. The query layer never opens a second store. */
    record Stores(FeatureCatalogStore features, CatalogExportBuildStore catalogExports,
            TrainingDatasetLifecycleStore trainingDatasets) {
        Stores {
            Objects.requireNonNull(features, "features");
            Objects.requireNonNull(catalogExports, "catalogExports");
            Objects.requireNonNull(trainingDatasets, "trainingDatasets");
        }
    }

    @GuardedBy("this")
    private Stores published;

    synchronized void publish(Stores stores) {
        if (published != null) {
            throw new IllegalStateException("Coordinator data catalog already published");
        }
        published = Objects.requireNonNull(stores, "dataCatalogStores");
    }

    synchronized Stores stores() {
        return published;
    }
}
