package org.pangrova.coordinator.indexing.lifecycle.gc;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeOutputAbsence;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeRetiredOutput;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeRetiredPublication;
import org.pangrova.persistence.indexing.api.metadata.IndexMetadataStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CancellationException;

/** One bounded sweep under the original index lifecycle and maintenance ownership. */
@Internal
public final class NativeIndexRetirementSweep {
    private static final Logger LOG = LoggerFactory.getLogger(NativeIndexRetirementSweep.class);
    private static final int PUBLICATIONS_PER_PASS = 8;
    private static final int OUTPUTS_PER_PAGE = 4;

    public interface OriginalRetirementRoute {
        /** The tenant enrolled by the same immutable signed retirement deployment. */
        String tenantId();
        /**
         * Resolve the currently authorized exact storage route from the original durable
         * publication and independently verified retirement role, never from an object URI.
         */
        ObjectLocation requireOriginal(NativeRetiredPublication publication);
    }

    private final IndexMetadataStore store;
    private final OriginalRetirementRoute authority;
    private final String tenantId;

    /** Creates a sweep bounded to the tenant enrolled by the verified retirement authority. */
    public NativeIndexRetirementSweep(IndexMetadataStore store, OriginalRetirementRoute authority) {
        this.store = Objects.requireNonNull(store);
        this.authority = Objects.requireNonNull(authority);
        this.tenantId = Objects.requireNonNull(authority.tenantId());
        if (tenantId.isBlank()) throw new IllegalArgumentException("Native retirement requires a qualified tenant");
    }

    void run(Instant cutoff, Runnable requireCurrent) {
        requireCurrent.run();
        for (var publication : store.pollNativeRetiredPublications(tenantId, cutoff, PUBLICATIONS_PER_PASS)) {
            requireCurrent.run();
            if (!tenantId.equals(publication.tenantId())) {
                throw new SecurityException("Native retirement discovery crossed its qualified tenant");
            }
            try {
                store.withIndexLifecycleLock(publication.indexId(), () -> retirePage(publication, requireCurrent));
            } catch (CancellationException lostOwner) {
                throw lostOwner;
            } catch (RuntimeException failure) {
                // A provider or owner rejection leaves the original version and the source pin pending.
                LOG.warn("action=native_index_retirement_deferred indexId={} errorClass={}",
                        publication.indexId(), failure.getClass().getSimpleName());
                requireCurrent.run();
            }
        }
    }

    private void retirePage(NativeRetiredPublication publication, Runnable requireCurrent) {
        if (!store.reserveNativeRetirementAttempt(publication, requireCurrent)) return;
        var pending = store.readPendingNativeOutputs(publication, OUTPUTS_PER_PAGE, requireCurrent);
        if (pending.isEmpty()) return;
        var page = pending.orElseThrow();
        if (page.isEmpty()) {
            store.sealNativeRetirement(publication, Instant.now(), requireCurrent);
            return;
        }
        requireCurrent.run();
        var route = Objects.requireNonNull(authority.requireOriginal(publication));
        validateRoute(page, route);
        if (!store.reserveNativeOutputReclaim(publication, OUTPUTS_PER_PAGE, page, requireCurrent)) return;
        List<NativeOutputAbsence> receipts = observe(publication, page, route, requireCurrent);
        store.recordNativeOutputAbsence(publication, OUTPUTS_PER_PAGE, receipts, Instant.now(), requireCurrent);
    }

    static List<NativeOutputAbsence> observe(NativeRetiredPublication publication, List<NativeRetiredOutput> page,
            ObjectLocation route, Runnable requireCurrent) {
        validateRoute(page, route);
        var profile = route.profile();
        requireCurrent.run();
        var receipts = new ArrayList<NativeOutputAbsence>();
        try (var owner = ObjectStoreProviders.openExplicit(profile)) {
            var accessor = owner.accessor(profile);
            for (var output : page) {
                requireCurrent.run();
                var evidence = accessor.reclaimRevisionWithEvidence(
                        route, output.revision(), output.checksumSha256(), requireCurrent);
                receipts.add(new NativeOutputAbsence(publication, output, evidence));
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Exact Native index version absence could not be observed", failure);
        }
        requireCurrent.run();
        return List.copyOf(receipts);
    }

    private static void validateRoute(List<NativeRetiredOutput> page, ObjectLocation route) {
        var profile = route.profile();
        var prefix = profile.type().name().toLowerCase(Locale.ROOT) + "://" + profile.bucket() + "/";
        for (var output : page) {
            route.requireRevisionPath(profile.type(), output.revision());
            if (!output.opaqueUri().equals(prefix + output.revision().objectKey())) {
                throw new SecurityException("Original Native index object differs from its immutable retirement route");
            }
        }
    }
}
