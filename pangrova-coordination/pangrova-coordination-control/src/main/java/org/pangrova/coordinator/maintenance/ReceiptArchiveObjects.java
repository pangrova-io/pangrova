package org.pangrova.coordinator.maintenance;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;

import java.io.IOException;
import java.nio.channels.SeekableByteChannel;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.LongConsumer;

/**
 * Physical immutable receipt archive objects. One original durable reservation
 * owns START/ACK/verification; this is not a root CAS, receipt retirement,
 * authorization service or a second object provider. The calling domain must
 * already authenticate the scope, original receipt/index proof and live hold.
 */
@Internal
public final class ReceiptArchiveObjects {
    private static final String CONTENT_TYPE = "application/octet-stream";

    private ReceiptArchiveObjects() {}

    /** Exact authenticated archive leaf range and complete immutable object identity. */
    public record ReceiptRange(ReservedObjectTransfer.Verified object, long offset, int length,
            String receiptSha256) {
        public ReceiptRange {
            Objects.requireNonNull(object, "original immutable archive object");
            long size = object.revision().sizeBytes();
            if (offset < 0 || length <= 0 || offset > size || length > size - offset
                    || !Sha256Digests.isSha256Hex(receiptSha256)) {
                throw new IllegalArgumentException("Invalid exact archived receipt range");
            }
        }
    }

    /** Pure expected target before the original host allocates its unique durable archive slot. */
    public static ReservedObjectTransfer.Intent preflight(ObjectStoreAccessor accessor, ObjectLocation location,
            String relativePath, long sizeBytes, String sha256, long maximumObjectBytes) {
        requireBound(sizeBytes, maximumObjectBytes);
        return ReservedObjectTransfer.preflight(accessor, location, relativePath, sizeBytes, sha256);
    }

    /** One original one-shot submission and joined readback on an already frozen source. */
    public static ReservedObjectTransfer.Verified submitPrepared(ObjectStoreAccessor accessor,
            ObjectLocation location, String relativePath, ReservedObjectTransfer.OriginalReservation reservation,
            SeekableByteChannel originalSource, long maximumObjectBytes, LongConsumer reserveReadback)
            throws IOException {
        Objects.requireNonNull(reservation, "original durable archive reservation");
        requireBound(reservation.intent().target().sizeBytes(), maximumObjectBytes);
        return ReservedObjectTransfer.submitPrepared(accessor, location, relativePath, reservation,
                originalSource, CONTENT_TYPE, reserveReadback);
    }

    /** Verification only with original durable ACK, never repeats a PUT or reads latest. */
    public static ReservedObjectTransfer.Verified recoverAcknowledged(ObjectStoreAccessor accessor,
            ObjectLocation location, String relativePath, ReservedObjectTransfer.OriginalReservation reservation,
            long maximumObjectBytes, LongConsumer reserveReadback) throws IOException {
        Objects.requireNonNull(reservation, "original durable archive reservation");
        requireBound(reservation.intent().target().sizeBytes(), maximumObjectBytes);
        return ReservedObjectTransfer.recoverAcknowledged(accessor, location, relativePath,
                reservation, reserveReadback);
    }

    /** Load a bounded exact immutable index/chunk object and verify all content. */
    public static byte[] readObject(ObjectStoreAccessor accessor, ObjectLocation location,
            ReservedObjectTransfer.Verified object, long maximumObjectBytes,
            LongConsumer reserveRead, Runnable requireCurrent) throws IOException {
        Objects.requireNonNull(object, "exact original immutable archive object");
        Objects.requireNonNull(reserveRead, "original read budget");
        Objects.requireNonNull(requireCurrent, "original current authority checkpoint");
        ExactObjectRevision revision = object.revision();
        requireBound(revision.sizeBytes(), maximumObjectBytes);
        // Reject mismatched original scope and unsupported provider before
        // reserving physical bytes or opening any historical provider request.
        location.requireRevisionPath(accessor.storageType(), revision);
        if (!accessor.supportsExactVersionReads()) {
            throw new IllegalArgumentException("Archived receipt requires exact version reads");
        }
        requireCurrent.run();
        reserveRead.accept(revision.sizeBytes());
        requireCurrent.run();
        return ExactObjectRangeTransfer.readVerified(accessor, location, revision,
                object.sha256(), maximumObjectBytes, requireCurrent);
    }

    /**
     * First bounded contract reads the whole independently hashed immutable
     * chunk, then the exact authenticated receipt range. All physical bytes
     * are charged. The returned bytes still require the original typed
     * receipt decoder and authenticated index proof; no authority is minted.
     */
    public static byte[] readReceipt(ObjectStoreAccessor accessor, ObjectLocation location,
            ReceiptRange range, long maximumObjectBytes, int maximumReceiptBytes,
            LongConsumer reserveRead, Runnable requireCurrent) throws IOException {
        Objects.requireNonNull(range, "validated archive leaf range");
        if (maximumReceiptBytes <= 0 || maximumReceiptBytes > ExactObjectRangeTransfer.MAX_RANGE_BYTES
                || range.length() > maximumReceiptBytes) {
            throw new IllegalArgumentException("Archived receipt exceeds its admitted bound");
        }
        byte[] chunk = readObject(accessor, location, range.object(), maximumObjectBytes,
                reserveRead, requireCurrent);
        int start = Math.toIntExact(range.offset());
        byte[] receipt = Arrays.copyOfRange(chunk, start, Math.addExact(start, range.length()));
        if (!Sha256Digests.equalSha256(range.receiptSha256(), Sha256Digests.sha256Hex(receipt))) {
            throw new IOException("Archived receipt bytes differ from the exact authenticated leaf");
        }
        requireCurrent.run();
        return receipt;
    }

    private static void requireBound(long size, long maximumObjectBytes) {
        if (maximumObjectBytes <= 0 || maximumObjectBytes > ExactObjectRangeTransfer.MAX_RANGE_BYTES
                || size <= 0 || size > maximumObjectBytes) {
            throw new IllegalArgumentException("Immutable archive object exceeds its admitted bound");
        }
    }
}
