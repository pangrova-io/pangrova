package org.pangrova.filesystem.api.object;

import java.io.InputStream;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.pangrova.filesystem.api.object.enums.ObjectNamespaceCreateOutcome;

import org.pangrova.common.api.annotation.Experimental;

/**
 * Optional filesystem capability for write-once objects in an exclusively owned physical prefix.
 * Backend checksum and metadata are required evidence, not locally synthesized values. Writes
 * submit once; a timeout is ambiguous and must not be converted into a failed precondition.
 * The caller closes the namespace before closing its provider.
 */
@Experimental
public interface VersionedObjectNamespace extends AutoCloseable {

    /** Streaming single-attempt conditional creation with a provider-verified SHA-256 checksum. */
    ObjectNamespaceCreateOutcome create(String key, Supplier<InputStream> bytes, long size, byte[] sha256, Map<String,
            String> tags);

    /** Read the current object in a write-once namespace only if it matches the declared length. */
    InputStream open(String key, long expectedSize);

    /** Prove size and SHA-256 from provider metadata, without fetching the data. */
    boolean matches(String key, long size, byte[] sha256);

    /** Return the metadata of a specific historical version; only definitive absence is empty. */
    Optional<Map<String, String>> metadata(Version version);

    /** First bounded page, including hidden versions and delete markers. Restart after deleting it. */
    Page firstPage(String relativeDirectory, int limit);

    /**
     * Reconcile a new allocation with provider-enforced exclusive write custody and complete
     * version/multipart history. Neither a bucket listing nor an observed object checksum
     * alone grants this capability. This operation cannot install authority or modify storage.
     */
    default void observeFreshAllocation(FreshAllocation expected, List<org.pangrova.common.file.ExactObjectRevision> originals, Runnable requireCurrent) {
        throw new UnsupportedOperationException("Independent native provider ownership observation unavailable");
    }

    /** Signed allocation inputs, never credentials or an authorization decision. */
    record FreshAllocation(String root, String providerScopeSha256, String account, String writer,
            String observer, String providerPolicySha256) {
        public FreshAllocation {
            if (root == null || root.isBlank() || writer == null || writer.isBlank() || observer == null || observer.isBlank() || observer.equals(writer) || account == null || account.isBlank()) {
                throw new IllegalArgumentException("Incomplete original provider allocation");
            }
            org.pangrova.common.crypto.Sha256Digests.requireSha256(providerScopeSha256, "allocation scope");
            org.pangrova.common.crypto.Sha256Digests.requireSha256(providerPolicySha256, "original provider policy");
        }
    }

    /**
     * Delete only addressed entries inside the caller's retired directory. All writers must be
     * durably fenced before calling: the literal "null" slot can be mutable on suspended buckets.
     * This directory retirement primitive is not exact-generation reclamation for shared objects.
     */
    void deleteRetiredVersions(String relativeDirectory, List<Version> versions);

    record Version(String scopeSha256, String key, String versionId, boolean deleteMarker) {
        public Version {
            if (!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(scopeSha256)
                    || key == null || key.isBlank() || versionId == null || versionId.isEmpty()) {
                throw new IllegalArgumentException("Missing storage version identity");
            }
        }
    }

    record Page(List<Version> versions, boolean truncated) {
        public Page { versions = List.copyOf(versions); }
    }

    record Timeouts(Duration call, Duration attempt) {
        public Timeouts {
            if (call == null || attempt == null || call.isNegative() || call.isZero()
                    || attempt.isNegative() || attempt.isZero() || attempt.compareTo(call) > 0) {
                throw new IllegalArgumentException("Invalid namespace request timeouts");
            }
        }
    }

    @Override
    void close();
}
