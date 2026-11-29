package org.pangrova.shuffle.server;

import java.io.InputStream;
import java.security.MessageDigest;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;

import org.pangrova.shuffle.checksum.ShuffleChecksums;

/** Shared immutable object storage for accepted canonical shuffle batches. */
interface ShuffleObjectStorage extends AutoCloseable {

    PutResult putImmutable(String key, Supplier<InputStream> data, long sizeBytes, byte[] sha256);

    PutResult putManifestNode(String key, byte[] bytes, byte[] sha256, UUID reservationId);

    enum PutResult {
        CONFIRMED,
        PRECONDITION_FAILED
    }

    /** A rejected conditional create can be an exact replay. Only matching bytes may be published. */
    default void verifyReplay(PutResult result, String key, long sizeBytes, byte[] sha256) {
        if (result == PutResult.PRECONDITION_FAILED
                && !MessageDigest.isEqual(sha256, ShuffleChecksums.sha256(get(key, sizeBytes)))) {
            throw new IllegalStateException("immutable shuffle object conflicts with existing content");
        }
    }

    Optional<ManifestWriteReceipt> manifestWriteReceipt(String key);

    void verifyStored(String key, long sizeBytes, byte[] sha256);

    byte[] get(String key, long sizeBytes);

    void delete(List<String> keys);

    ObjectPage listPrefixPage(String prefix, String after, int limit);

    record ObjectPage(List<String> keys, String next) {
        public ObjectPage {
            keys = List.copyOf(keys);
        }
    }

    record ManifestWriteReceipt(String objectKey, UUID reservationId) {}

    @Override
    void close();
}
