package org.pangrova.coordinator.feature;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.Objects;
import java.util.function.LongConsumer;

/** The one package-private transfer of immutable Dataset page bytes; typed
 * directory identity and live ownership stay with the original caller. */
final class DatasetImmutablePageTransfer {
    private final byte[] bytes;
    private final String contentSha256;
    private final String contentType;

    DatasetImmutablePageTransfer(byte[] canonical, String contentType) {
        // Both typed wrappers transfer their newly encoded, private byte array.
        bytes = Objects.requireNonNull(canonical);
        contentSha256 = Sha256Digests.sha256Hex(bytes);
        this.contentType = Objects.requireNonNull(contentType);
    }

    long sizeBytes() { return bytes.length; }
    String contentSha256() { return contentSha256; }

    ReservedObjectTransfer.Intent preflight(ObjectStoreAccessor accessor, ObjectLocation location, String path) {
        return ReservedObjectTransfer.preflight(accessor, location, path, sizeBytes(), contentSha256);
    }

    ExactObjectRevision submit(ObjectStoreAccessor accessor, ObjectLocation location, String path,
            ReservedObjectTransfer.OriginalReservation reservation, LongConsumer readback) throws IOException {
        var original = requireReservation(location, path, reservation);
        if (!original.equals(preflight(accessor, location, path))) {
            throw new IllegalArgumentException("Original immutable page reservation differs from writable route");
        }
        reservation.requireCurrent();
        Objects.requireNonNull(readback, "original readback budget").accept(sizeBytes());
        reservation.requireCurrent();
        requireReservation(location, path, reservation);
        var verified = ReservedObjectTransfer.submit(accessor, location, path, reservation,
                new ByteArrayInputStream(bytes), contentType);
        return requireExact(original, verified);
    }

    ExactObjectRevision recoverAcknowledged(ObjectStoreAccessor accessor, ObjectLocation location, String path,
            ReservedObjectTransfer.OriginalReservation reservation, LongConsumer readback) throws IOException {
        var original = requireReservation(location, path, reservation);
        var verified = ReservedObjectTransfer.recoverAcknowledged(accessor, location, path, reservation, readback);
        return requireExact(original, verified);
    }

    private ReservedObjectTransfer.Intent requireReservation(ObjectLocation location, String path,
            ReservedObjectTransfer.OriginalReservation reservation) {
        var expected = new ReservedObjectTransfer.Intent(location.exactTarget(path, sizeBytes()), contentSha256);
        if (!expected.equals(reservation.intent())) {
            throw new IllegalArgumentException("Original immutable page reservation differs from its frozen bytes");
        }
        return expected;
    }

    private ExactObjectRevision requireExact(ReservedObjectTransfer.Intent expected,
            ReservedObjectTransfer.Verified result)
            throws IOException {
        var revision = result.revision();
        if (!expected.target().acknowledged(revision.versionId()).equals(revision)
                || !Sha256Digests.equalSha256(contentSha256, result.sha256())) {
            throw new IOException("Verified immutable page differs from original reservation");
        }
        return revision;
    }

    static byte[] read(ObjectStoreAccessor accessor, ObjectLocation location, ExactObjectRevision revision,
            String contentSha256, long maxBytes, LongConsumer reserveRead, Runnable requireCurrent) throws IOException {
        Objects.requireNonNull(reserveRead, "original read budget");
        Objects.requireNonNull(requireCurrent, "original owner checkpoint");
        location.requireRevisionPath(accessor.storageType(), revision);
        if (!accessor.supportsExactVersionReads()) {
            throw new IllegalArgumentException("Exact immutable page version reads are unavailable");
        }
        requireCurrent.run();
        reserveRead.accept(revision.sizeBytes());
        requireCurrent.run();
        return ExactObjectRangeTransfer.readVerified(accessor, location, revision, contentSha256, maxBytes,
                requireCurrent);
    }
}
