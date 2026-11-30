package org.pangrova.filesystem.api.blob;

import java.io.IOException;
import java.nio.file.Path;
import java.util.function.LongConsumer;

import org.pangrova.common.api.annotation.Internal;

/** Backend identity and admitted I/O for durable preparation, independent of any source protocol. */
@Internal
public interface ManagedBlobStorage extends BlobStorage {
    /** Admits each payload request before I/O; hidden payload retries must not reuse its allowance. */
    void publish(BlobObjectId object, Path stagedContent, LongConsumer writeAdmission) throws IOException;

    /** One provider-specific incomplete publication, scoped to exact content and configured backend. */
    record MultipartHandle(BlobObjectId object, String backendSha256, String uploadId) {
        private static final int MAX_UPLOAD_ID_CHARS = 4096;

        public MultipartHandle {
            java.util.Objects.requireNonNull(object);
            if (!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(backendSha256)
                    || uploadId == null || uploadId.isBlank() || uploadId.length() > MAX_UPLOAD_ID_CHARS
                    || uploadId.codePoints().anyMatch(Character::isISOControl)) {
                throw new IllegalArgumentException("Incomplete managed multipart authority");
            }
        }
        @Override public String toString() { return "ManagedMultipartHandle[redacted]"; }
    }

    /** ABORTED closes only the incomplete upload ID; it never asserts object absence or deletion. */
    enum MultipartDisposition { OWN_COMPLETED, EXISTING, ABORTED }

    /** An exact provider resolution; only an original successful write may identify its authored version. */
    record MultipartResolution(MultipartHandle handle, MultipartDisposition disposition, String authoredVersion) {
        private static final int MAX_VERSION_CHARS = 4096;

        public MultipartResolution {
            java.util.Objects.requireNonNull(handle);
            java.util.Objects.requireNonNull(disposition);
            if (authoredVersion != null && (disposition != MultipartDisposition.OWN_COMPLETED
                    || authoredVersion.isBlank() || authoredVersion.length() > MAX_VERSION_CHARS
                    || "null".equals(authoredVersion)
                    || authoredVersion.codePoints().anyMatch(Character::isISOControl))) {
                throw new IllegalArgumentException("Invalid managed multipart publication version");
            }
        }
    }

    /** The caller acknowledges the exact durable upload handle before any part is transferred. */
    interface MultipartObserver {
        void opened(MultipartHandle handle) throws IOException;
        void resolved(MultipartResolution resolution) throws IOException;
    }

    /** Bounded multipart publication; uncertainty keeps the acknowledged handle for exact recovery. */
    default void publishMultipart(BlobObjectId object, Path stagedContent, LongConsumer writeAdmission,
            MultipartObserver observer) throws IOException {
        throw new UnsupportedOperationException("Managed multipart publication is not qualified for this backend");
    }

    /** Settles an exact incomplete handle; only provider-confirmed upload absence is successful. */
    default void abortMultipart(MultipartHandle handle) throws IOException {
        throw new UnsupportedOperationException("Managed multipart abort is not qualified for this backend");
    }

    /** Opens exactly one admitted complete positive-length range, with explicit cancellation. */
    BlobInputStream open(BlobObjectId object, LongConsumer readAdmission) throws IOException;

    /** Exact independently admitted subrange for bounded large-object verification. */
    default BlobInputStream openRange(BlobObjectId object, long offset, long length, LongConsumer readAdmission)
            throws IOException {
        if (offset == 0 && length == object.size()) return open(object, readAdmission);
        throw new UnsupportedOperationException("Managed subrange verification is not qualified for this backend");
    }

    /** Verifies an empty object without attempting an empty payload range. */
    void verifyEmptyPublication(BlobObjectId object) throws IOException;

    enum PublicationPresence { PRESENT, ABSENT }

    /** Exact metadata probe; only a provider-definitive absence may permit replay, never a timeout or denial. */
    default PublicationPresence probePublication(BlobObjectId object) throws IOException {
        throw new UnsupportedOperationException("Managed publication probe is not qualified for this provider");
    }

    /** Returns the physical location of this content identity. */
    String objectUri(BlobObjectId object);

    /** Returns the logical namespace selected by process assembly. */
    String rootUri();

    /** Returns a non-secret physical backend fingerprint, rechecked before managed I/O. */
    String backendIdentitySha256();
}
