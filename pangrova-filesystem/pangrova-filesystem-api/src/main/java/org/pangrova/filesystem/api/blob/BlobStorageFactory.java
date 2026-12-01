package org.pangrova.filesystem.api.blob;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.filesystem.api.object.ObjectLocation;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/** Creates one governed FILE backend for a Worker. Discovery must not allocate backend resources. */
@Experimental
public interface BlobStorageFactory {
    int API_VERSION = 1;

    /** Stable logical scope of the dedicated process-owned exact FILE root. */
    String EXACT_MANAGED_SCOPE = "pangrova-managed-file";

    /** Stable deployment ID selected by the host's storage-backend configuration. */
    String providerId();

    int apiVersion();

    /** Looks up a compatible factory in the installed inventory before any backend client is opened. */
    static BlobStorageFactory select(Map<String, String> configuration, Iterable<BlobStorageFactory> factories) {
        String selected = configuration.get("file.storage-backend");
        if (selected == null || selected.isBlank()) {
            throw new IllegalArgumentException("file.storage-backend is required");
        }
        var installed = new HashMap<String, BlobStorageFactory>();
        for (var factory : factories) {
            String id = factory.providerId();
            if (id == null || id.isBlank() || factory.apiVersion() != API_VERSION) {
                throw new IllegalArgumentException("Invalid FILE storage factory: " + id);
            }
            if (installed.putIfAbsent(id, factory) != null) {
                throw new IllegalArgumentException("Duplicate FILE storage backend: " + id);
            }
        }
        var factory = installed.get(selected.trim());
        if (factory == null) {
            throw new IllegalArgumentException("Unsupported FILE storage backend: " + selected.trim());
        }
        return factory;
    }

    /**
     * Resolves the configured exact versioned object root without allocating a provider client.
     * Empty means this installed backend has no such route; it must not fall back to governed
     * content addressing. A route is configuration identity, not proof of remote bucket qualification.
     */
    default Optional<ObjectLocation> exactManagedLocation(Map<String, String> configuration) {
        return Optional.empty();
    }

    /** Uses the same installed provider selection for control and execution's typed exact FILE root. */
    static ObjectLocation requireExactManagedLocation(Map<String, String> configuration,
            Iterable<BlobStorageFactory> factories) {
        var location = select(configuration, factories).exactManagedLocation(configuration)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Configured FILE backend has no qualified exact managed location"));
        if (!EXACT_MANAGED_SCOPE.equals(location.profile().name()) || location.baseKey().isEmpty()
                || !location.profile().credentials().isEmpty()
                || !location.profile().prefix().equals(location.baseKey())) {
            throw new IllegalArgumentException("Exact FILE root must be dedicated and credential-free");
        }
        location.exactTarget("publication/validation", 0);
        return location;
    }

    /** Validates the selected backend's settings and creates an instance owned by the caller. */
    BlobStorage create(Map<String, String> configuration);
}
