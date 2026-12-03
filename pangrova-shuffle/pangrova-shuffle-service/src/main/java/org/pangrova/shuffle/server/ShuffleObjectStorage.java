package org.pangrova.shuffle.server;

import java.io.InputStream;
import java.security.MessageDigest;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import org.pangrova.filesystem.api.object.VersionedObjectNamespace;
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

    Optional<ManifestWriteReceipt> manifestWriteReceipt(VersionedObjectNamespace.Version version);

    void verifyStored(String key, long sizeBytes, byte[] sha256);

    byte[] get(String key, long sizeBytes);

    void deleteVersions(String retiredDirectory, List<VersionedObjectNamespace.Version> versions);

    VersionedObjectNamespace.Page listVersions(String prefix, int limit);

    record ManifestWriteReceipt(String objectKey, UUID reservationId) {}

    @Override
    void close();
}
