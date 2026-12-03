package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.persistence.ai.postgresql.controlplane.AiInfrastructureStores;
import org.pangrova.persistence.ai.postgresql.controlplane.DataCatalogStores;

import javax.annotation.concurrent.GuardedBy;
import javax.sql.DataSource;
import java.util.Objects;

/** Publishes the one-shot catalog composition and lazily retains its explicit compatibility view. */
@ThreadSafe
final class CoordinatorDataCatalog {
    @GuardedBy("this")
    private PublishedCatalog published;
    @GuardedBy("this")
    private AiInfrastructureStores legacy;

    synchronized void publish(DataSource source, DataCatalogStores stores) {
        if (published != null) {
            throw new IllegalStateException("Coordinator data catalog already published");
        }
        published = new PublishedCatalog(Objects.requireNonNull(source, "dataSource"),
                Objects.requireNonNull(stores, "dataCatalogStores"));
    }

    synchronized DataCatalogStores stores() {
        return published == null ? null : published.stores();
    }

    synchronized AiInfrastructureStores legacyView() {
        if (published == null) {
            return null;
        }
        if (legacy == null) {
            // Constructs persistence objects only; no I/O or external callback is invoked.
            legacy = AiInfrastructureStores.compatibilityView(published.source(), published.stores());
        }
        return legacy;
    }

    private record PublishedCatalog(DataSource source, DataCatalogStores stores) { }
}
