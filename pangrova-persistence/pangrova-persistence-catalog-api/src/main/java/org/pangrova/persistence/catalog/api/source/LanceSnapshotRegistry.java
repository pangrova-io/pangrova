package org.pangrova.persistence.catalog.api.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;

/**
 * Storage port for external Lance snapshot registrations.
 *
 * <p>A registration is a producer declaration, not an observed table head,
 * a read grant, or proof that the declared manifest is available.</p>
 */
@Internal
public interface LanceSnapshotRegistry {

    /**
     * Records one externally produced snapshot registration and returns the persisted receipt.
     * An exact replay returns the original registration; different immutable content for the
     * same dataset version is rejected instead of being silently discarded.
     */
    RegisteredSnapshot register(RegisteredSnapshot snapshot);

    /** Returns all registered snapshots for the given dataset URI. */
    List<RegisteredSnapshot> listByDataset(String datasetUri);

    /** Immutable snapshot metadata accepted from an external producer. */
    record RegisteredSnapshot(String datasetUri, long version, String manifestPath,
            String manifestSha256, String schemaSha256, long registeredAtMs) {
        private static final int MAX_DATASET_URI_BYTES = 8192;
        private static final int MAX_MANIFEST_PATH_BYTES = 4096;

        public RegisteredSnapshot {
            datasetUri = boundedText(datasetUri, "datasetUri", MAX_DATASET_URI_BYTES);
            manifestPath = boundedText(manifestPath, "manifestPath", MAX_MANIFEST_PATH_BYTES);
            if (version <= 0) {
                throw new IllegalArgumentException("version must be positive");
            }
            manifestSha256 = manifestSha256 == null ? null : manifestSha256.strip();
            schemaSha256 = schemaSha256 == null ? null : schemaSha256.strip();
            if (!Sha256Digests.isSha256Hex(manifestSha256) || !Sha256Digests.isSha256Hex(schemaSha256)) {
                throw new IllegalArgumentException("manifestSha256 and schemaSha256 must be 64 lowercase hex digits");
            }
        }

        private static String boundedText(String input, String name, int maxUtf8Bytes) {
            if (input == null || input.isBlank()) {
                throw new IllegalArgumentException(name + " is required");
            }
            String text = input.strip();
            if (text.length() > maxUtf8Bytes || text.indexOf('\0') >= 0
                    || text.getBytes(StandardCharsets.UTF_8).length > maxUtf8Bytes) {
                throw new IllegalArgumentException(name + " exceeds the stored text contract");
            }
            return text;
        }

        /** Builds a registered snapshot from external input, stamping the current time. */
        public static RegisteredSnapshot fromExternal(String datasetUri, long version, String manifestPath,
                String manifestSha256, String schemaSha256) {
            return new RegisteredSnapshot(datasetUri, version, manifestPath,
                    manifestSha256, schemaSha256, System.currentTimeMillis());
        }
    }

    /** Finds a single snapshot registration by dataset URI and version. */
    Optional<RegisteredSnapshot> find(String datasetUri, long version);
}
