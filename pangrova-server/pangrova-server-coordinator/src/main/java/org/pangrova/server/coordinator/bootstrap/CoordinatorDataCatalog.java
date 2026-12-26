package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.persistence.ai.postgresql.controlplane.DataCatalogStores;

import javax.annotation.concurrent.GuardedBy;
import java.util.Objects;

/** Publishes the one selected data catalog composition exactly once. */
@ThreadSafe
final class CoordinatorDataCatalog {
    @GuardedBy("this")
    private DataCatalogStores published;

    synchronized void publish(DataCatalogStores stores) {
        if (published != null) {
            throw new IllegalStateException("Coordinator data catalog already published");
        }
        published = Objects.requireNonNull(stores, "dataCatalogStores");
    }

    synchronized DataCatalogStores stores() {
        return published;
    }
}
