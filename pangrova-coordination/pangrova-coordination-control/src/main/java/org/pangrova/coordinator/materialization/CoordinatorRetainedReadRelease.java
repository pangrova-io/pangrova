package org.pangrova.coordinator.materialization;

import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Role;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadReleaseStore;

import java.util.Objects;

/** Private positive retirement-to-connector release; never authorizes execution or physical drop. */
final class CoordinatorRetainedReadRelease {
    private final CatalogRegistry catalogs;
    private final MaterializationRetainedReadReleaseStore store;

    CoordinatorRetainedReadRelease(CatalogRegistry catalogs, MaterializationRetainedReadReleaseStore store) {
        this.catalogs = Objects.requireNonNull(catalogs, "catalogs");
        this.store = Objects.requireNonNull(store, "store");
    }

    MaterializationRetainedReadReleaseStore.Intent release(AttemptId attempt, Role role) {
        var intent = store.begin(attempt, role);
        if (intent.confirmed()) return intent;
        var selected = intent.selection();
        var deployment = RetainedCatalogDeployment.open(catalogs, selected.source().catalog(), intent.scope().tenant())
                .requireExpected(selected.identity().catalogSha256());
        var provider = CoordinatorRetainedReadHolds.provider(deployment, selected.source());
        if (!provider.recognizesExactReadToken(selected.snapshot())) {
            throw new IllegalStateException("Retained read release cannot reinterpret a legacy snapshot token");
        }
        var observed = provider.releaseRetainedRead(intent.request());
        deployment.verifyCurrent();
        if (!observed.matches(intent.request())) {
            throw new IllegalStateException("Retained read release differs from the original durable intent");
        }
        return store.confirm(intent, observed, deployment.fingerprint());
    }
}
