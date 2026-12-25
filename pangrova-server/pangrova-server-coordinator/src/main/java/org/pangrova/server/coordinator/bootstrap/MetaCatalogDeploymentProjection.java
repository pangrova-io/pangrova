package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Read-only local projection of the verified Coordinator catalog baseline.
 * The projection is installed only from a complete verified Meta baseline cut;
 * it owns no persistence and never accepts an independent catalog mutation.
 */
final class MetaCatalogDeploymentProjection implements CatalogDeploymentRepository {
    private volatile State current = new State(Map.of(), Map.of());

    private record State(Map<String, CatalogDescriptor> current,
            Map<String, CatalogDescriptor> history) {
        State {
            current = Collections.unmodifiableMap(new TreeMap<>(current));
            history = Collections.unmodifiableMap(new LinkedHashMap<>(history));
        }

        static String revisionKey(String name, String incarnationId, long revision) {
            return name + "\u0000" + incarnationId + "\u0000" + revision;
        }
    }

    /** Atomically installs one complete verified roster. Returns the newly projected descriptors. */
    synchronized List<CatalogDescriptor> install(List<CatalogDescriptor> verifiedDescriptors, int maximumCatalogs) {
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
        var prior = current;
        var history = new LinkedHashMap<>(prior.history());
        for (var descriptor : selected.values()) {
            var identity = new CatalogDeploymentIdentity(descriptor.name(), descriptor.incarnationId(),
                    descriptor.revision());
            var key = State.revisionKey(descriptor.name(), descriptor.incarnationId(), descriptor.revision());
            var priorRevision = history.get(key);
            if (priorRevision != null && !priorRevision.equals(descriptor)) {
                throw new IllegalStateException("Verified catalog revision changed its immutable descriptor: "
                        + identity);
            }
            history.put(key, descriptor);
        }
        var unchanged = new ArrayList<CatalogDescriptor>();
        for (var descriptor : selected.values()) {
            if (!descriptor.equals(prior.current.get(descriptor.name()))) {
                unchanged.add(descriptor);
            }
        }
        current = new State(selected, history);
        return List.copyOf(unchanged);
    }

    @Override
    public void saveCatalogDescriptor(CatalogDescriptor descriptor) {
        throw readOnly();
    }

    @Override
    public Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
        Objects.requireNonNull(name, "name");
        return Optional.ofNullable(current.current().get(name));
    }

    @Override
    public Optional<CatalogDescriptor> findCatalogDescriptorRevision(
            String name, String incarnationId, long revision) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(incarnationId, "incarnationId");
        return Optional.ofNullable(current.history().get(State.revisionKey(name, incarnationId, revision)));
    }

    @Override
    public boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
        throw readOnly();
    }

    @Override
    public List<CatalogDescriptor> listAllCatalogDescriptors() {
        return List.copyOf(current.current().values());
    }

    private static UnsupportedOperationException readOnly() {
        return new UnsupportedOperationException(
                "Verified Meta catalog baseline projection is read-only; catalog mutations require the Meta owner");
    }
}
