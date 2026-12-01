package org.pangrova.coordinator.materialization;

import org.pangrova.coordinator.metadata.RetainedCatalogDeployment;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Role;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadReleaseStore;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRetainedReadReleaseStore.PendingMember;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.Optional;

/** Private positive retirement-to-connector release; never authorizes execution or physical drop. */
final class CoordinatorRetainedReadRelease {
    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorRetainedReadRelease.class);

    private final CatalogRegistry catalogs;
    private final MaterializationRetainedReadReleaseStore store;
    private Optional<PendingMember> cursor = Optional.empty();

    CoordinatorRetainedReadRelease(CatalogRegistry catalogs, MaterializationRetainedReadReleaseStore store) {
        this.catalogs = Objects.requireNonNull(catalogs, "catalogs");
        this.store = Objects.requireNonNull(store, "store");
    }

    record SweepReport(int examined, int confirmed, int failed) {}

    /** The existing leader maintenance loop owns one bounded member page per tick. */
    synchronized SweepReport sweep(int budget) {
        if (budget <= 0) throw new IllegalArgumentException("Retained release budget must be positive");
        int limit = Math.min(budget, MaterializationRetainedReadReleaseStore.MAX_CANDIDATE_PAGE);
        var candidates = store.pendingAfter(cursor, limit);
        int confirmed = 0;
        int failed = 0;
        for (var candidate : candidates) {
            // Advance past a blocked member, even on connector failure. A later tick wraps and retries it.
            cursor = Optional.of(candidate);
            try {
                if (!release(candidate.attempt(), candidate.role()).confirmed()) {
                    throw new IllegalStateException("Retained release did not confirm its original receipt");
                }
                confirmed++;
            } catch (RuntimeException failure) {
                failed++;
                LOG.warn("event=materialization_retained_read_release_failed attempt={} role={} error={}",
                        candidate.attempt().value(), candidate.role(), failure.getMessage(), failure);
            }
        }
        if (candidates.size() < limit) cursor = Optional.empty();
        return new SweepReport(candidates.size(), confirmed, failed);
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
