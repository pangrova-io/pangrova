package org.pangrova.server.coordinator.bootstrap.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.CoordinatorMembershipSession.CatalogPublication;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Read-only local projection of the verified Coordinator catalog baseline and
 * its contiguous journal updates. It owns no persistence and never accepts
 * an independent catalog mutation.
 */
@Internal
public final class MetaCatalogDeploymentProjection implements CatalogDeploymentRepository {
    private final AtomicReference<Map<String, CatalogDescriptor>> current = new AtomicReference<>(Map.of());
    private final Map<CatalogDeploymentIdentity, CatalogDescriptor> history = new ConcurrentHashMap<>();

    /** A complete roster replaces every current cell when the original MarkReady is confirmed. */
    CatalogPublication prepare(List<CatalogDescriptor> verifiedDescriptors, int maximumCatalogs) {
        return prepare(verifiedDescriptors, maximumCatalogs, true);
    }

    /** A contiguous interval only replaces its affected cells. */
    CatalogPublication prepareChanges(List<CatalogDescriptor> affected, int maximumCatalogs) {
        return prepare(affected, maximumCatalogs, false);
    }

    private CatalogPublication prepare(List<CatalogDescriptor> verifiedDescriptors, int maximumCatalogs,
            boolean complete) {
        var prior = current.get();
        Objects.requireNonNull(verifiedDescriptors, "verifiedDescriptors");
        var descriptors = List.copyOf(verifiedDescriptors);
        if (maximumCatalogs <= 0 || descriptors.size() > maximumCatalogs) {
            throw new IllegalArgumentException("Verified catalog baseline exceeds its committed bound");
        }
        var selected = new TreeMap<String, CatalogDescriptor>();
        for (var descriptor : descriptors) {
            Objects.requireNonNull(descriptor, "catalog descriptor");
            if (selected.putIfAbsent(descriptor.name(), descriptor) != null) {
                throw new IllegalArgumentException("Duplicate verified catalog baseline name: " + descriptor.name());
            }
        }
        if (!complete) {
            prior.forEach(selected::putIfAbsent);
            if (selected.size() > maximumCatalogs) {
                throw new IllegalArgumentException("Verified catalog interval exceeds the complete roster bound");
            }
        }
        for (var descriptor : descriptors) {
            var identity = descriptor.identity();
            var previous = revision(prior, identity);
            if (previous != null && !previous.equals(descriptor)) {
                throw new IllegalStateException("Verified catalog revision changed its immutable descriptor: "
                        + identity);
            }
        }
        // Archive only previously acknowledged cells, before their replacement can become
        // visible. An abandoned candidate adds no new identity. Work is bounded by the
        // installed roster and never copies the history accumulated across earlier cuts.
        prior.forEach((name, descriptor) -> {
            if (!descriptor.equals(selected.get(name))) history.putIfAbsent(descriptor.identity(), descriptor);
        });
        return CatalogPublication.replace(current, prior, Collections.unmodifiableMap(selected));
    }

    private CatalogDescriptor revision(Map<String, CatalogDescriptor> roster, CatalogDeploymentIdentity identity) {
        var active = roster.get(identity.catalogName());
        return active != null && identity.equals(active.identity()) ? active : history.get(identity);
    }

    @Override
    public void saveCatalogDescriptor(CatalogDescriptor descriptor) {
        throw readOnly();
    }

    @Override
    public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
        Objects.requireNonNull(name, "name");
        return Optional.ofNullable(current.get().get(name));
    }

    @Override
    public Optional<CatalogDescriptor> findCatalogDescriptorRevision(
            String name, String incarnationId, long revision) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(incarnationId, "incarnationId");
        if (name.isBlank() || incarnationId.isBlank() || revision < 1) return Optional.empty();
        var identity = new CatalogDeploymentIdentity(name, incarnationId, revision);
        return Optional.ofNullable(revision(current.get(), identity));
    }

    @Override
    public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
        throw readOnly();
    }

    @Override
    public List<CatalogDescriptor> listAllCatalogDescriptors() {
        return List.copyOf(current.get().values());
    }

    private static UnsupportedOperationException readOnly() {
        return new UnsupportedOperationException(
                "Verified Meta catalog baseline projection is read-only; catalog mutations require the Meta owner");
    }
}
