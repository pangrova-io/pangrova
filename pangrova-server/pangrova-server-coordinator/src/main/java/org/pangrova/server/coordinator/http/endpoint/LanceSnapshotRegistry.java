package org.pangrova.server.coordinator.http.endpoint;

import java.util.List;
import java.util.Optional;

/**
 * Storage port for external Lance snapshot registrations.
 *
 * <p>The coordinator persists snapshot metadata registered by external producers
 * so that query planning can discover them. Implementations may be backed by
 * the Native Worker control plane or an in-memory store for testing.</p>
 */
public interface LanceSnapshotRegistry {

    /**
     * Records one externally produced snapshot registration and returns the persisted receipt.
     * An exact replay returns the original registration; different immutable content for the
     * same dataset version is rejected instead of being silently discarded.
     */
    RegisteredSnapshot register(RegisteredSnapshot snapshot);

    /** The same dataset version was already registered with different immutable content. */
    final class SnapshotConflictException extends RuntimeException {
        public SnapshotConflictException(String message) {
            super(message);
        }
    }

    /** Returns all registered snapshots for the given dataset URI. */
    List<RegisteredSnapshot> listByDataset(String datasetUri);

    /** Immutable snapshot metadata accepted from an external producer. */
    record RegisteredSnapshot(String datasetUri, long version, String manifestPath,
            String manifestSha256, String schemaSha256, long registeredAtMs) {
        public RegisteredSnapshot {
            if (datasetUri == null || datasetUri.isBlank()) {
                throw new IllegalArgumentException("datasetUri is required");
            }
            if (version <= 0) {
                throw new IllegalArgumentException("version must be positive");
            }
            if (manifestPath == null || manifestPath.isBlank()) {
                throw new IllegalArgumentException("manifestPath is required");
            }
            if (manifestSha256 == null || manifestSha256.isBlank()) {
                throw new IllegalArgumentException("manifestSha256 is required");
            }
            if (schemaSha256 == null || schemaSha256.isBlank()) {
                throw new IllegalArgumentException("schemaSha256 is required");
            }
            datasetUri = datasetUri.strip();
            manifestPath = manifestPath.strip();
            manifestSha256 = manifestSha256.strip();
            schemaSha256 = schemaSha256.strip();
        }

        /** Builds a registered snapshot from external input, stamping the current time. */
        static RegisteredSnapshot fromExternal(String datasetUri, long version, String manifestPath,
                String manifestSha256, String schemaSha256) {
            return new RegisteredSnapshot(datasetUri, version, manifestPath,
                    manifestSha256, schemaSha256, System.currentTimeMillis());
        }
    }

    /** Finds a single snapshot registration by dataset URI and version. */
    default Optional<RegisteredSnapshot> find(String datasetUri, long version) {
        return listByDataset(datasetUri).stream()
                .filter(s -> s.version() == version)
                .findFirst();
    }
}
