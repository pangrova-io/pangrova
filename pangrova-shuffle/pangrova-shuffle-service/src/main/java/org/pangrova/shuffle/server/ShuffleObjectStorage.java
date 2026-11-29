package org.pangrova.shuffle.server;

import java.io.InputStream;
import java.security.MessageDigest;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import org.pangrova.shuffle.checksum.ShuffleChecksums;
import org.pangrova.shuffle.server.enums.PutResult;

/** Shared immutable object storage for accepted canonical shuffle batches. */
interface ShuffleObjectStorage extends AutoCloseable {

    PutResult putImmutable(String key, Supplier<InputStream> data, long sizeBytes, byte[] sha256);

    PutResult putManifestNode(String key, byte[] bytes, byte[] sha256, UUID reservationId);

    /** A rejected conditional create can be an exact replay. Only matching bytes may be published. */
    default void verifyReplay(PutResult result, String key, long sizeBytes, byte[] sha256) {
        if (result == PutResult.CONDITIONAL_WRITE_REJECTED
                && !MessageDigest.isEqual(sha256, ShuffleChecksums.sha256(get(key, sizeBytes)))) {
            throw new IllegalStateException("immutable shuffle object conflicts with existing content");
        }
    }

    Optional<ManifestWriteReceipt> manifestWriteReceipt(StoredVersion version);

    void verifyStored(String key, long sizeBytes, byte[] sha256);

    byte[] get(String key, long sizeBytes);

    void deleteVersions(List<StoredVersion> versions);

    VersionPage listVersions(String prefix, int limit);

    record StoredVersion(String key, String versionId, boolean deleteMarker) {}

    record VersionPage(List<StoredVersion> versions, boolean truncated) {
        public VersionPage {
            versions = List.copyOf(versions);
        }
    }

    record ManifestWriteReceipt(String objectKey, UUID reservationId) {}

    @Override
    void close();
}
