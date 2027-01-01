package org.pangrova.metadata.testinfra;

import org.pangrova.metadata.api.catalog.CatalogDeploymentIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.catalog.api.catalog.CatalogDeploymentRepository;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Two service instances can observe different installed handles and share one current catalog revision. */
public final class CatalogRevisions implements CatalogDeploymentRepository {
    private final Map<String, CatalogDescriptor> current = new LinkedHashMap<>();
    private final Map<CatalogDeploymentIdentity, CatalogDescriptor> history = new LinkedHashMap<>();

    @Override public synchronized void saveCatalogDescriptor(CatalogDescriptor descriptor) {
        var before = current.get(descriptor.name());
        if (descriptor.equals(before)) return;
        if (before != null && (!before.incarnationId().equals(descriptor.incarnationId())
                || before.revision() + 1 != descriptor.revision() || before.deploymentUse() != descriptor.deploymentUse())
                || history.putIfAbsent(descriptor.identity(), descriptor) != null) {
            throw new IllegalArgumentException("Not a new catalog revision");
        }
        current.put(descriptor.name(), descriptor);
    }

    @Override public synchronized Optional<CatalogDescriptor> getCatalogDescriptor(String name) {
        return Optional.ofNullable(current.get(name));
    }

    @Override public synchronized Optional<CatalogDescriptor> findCatalogDescriptorRevision(
            String name, String incarnation, long revision) {
        return Optional.ofNullable(history.get(new CatalogDeploymentIdentity(name, incarnation, revision)));
    }

    @Override public synchronized boolean deleteCatalogDescriptor(CatalogDeploymentIdentity expected) {
        var previous = current.get(expected.catalogName());
        return previous != null && previous.identity().equals(expected)
                && current.remove(expected.catalogName(), previous);
    }

    @Override public synchronized List<CatalogDescriptor> listAllCatalogDescriptors() {
        return List.copyOf(current.values());
    }
}
