package org.pangrova.filesystem.api.object;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Objects;
import java.util.function.LongConsumer;

/**
 * Provider-neutral physical transfer of an already allocated, never-reused object reservation.
 * Only the host's durable authority can allocate, start, acknowledge or confirm the reservation.
 * In particular, a generation page is not a table-write reservation. This class owns neither
 * domain's persistent state, publication, retries, credential leases or reclamation.
 */
@Internal
public final class ReservedObjectTransfer {
    private static final int PREPARED_MEMBER_WINDOW_BYTES = 64 * 1024;

    private ReservedObjectTransfer() {}

    /** Pure expected target and content digest, not proof that a reservation exists. */
    public record Intent(ExactObjectRevision.Target target, String sha256) {
        public Intent {
            Objects.requireNonNull(target, "target");
            if (!Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Reserved object requires its original expected digest");
            }
        }
    }

    /** Original version and independently verified content. It is not a publication or deletion grant. */
    public record Verified(ExactObjectRevision revision, String sha256) {
        public Verified {
            Objects.requireNonNull(revision, "revision");
            if (!Sha256Digests.isSha256Hex(sha256)) {
                throw new IllegalArgumentException("Verified object requires its complete content digest");
            }
        }
    }

    /**
     * Bound host adapter for one actual, durable reservation. Every state transition must be
     * committed before return. START is an atomic one-shot transition; ambiguous START or PUT
     * keeps the key held. The original ACK must be retained before later verification even if
     * the owner loses its live execution during the joined call. Recovery never submits a PUT.
     */
    public interface OriginalReservation {
        Intent intent();
        /** Cheap live-owner/deadline checkpoint; durable transitions independently fence the original host. */
        void requireCurrent();
        void start() throws IOException;
        void acknowledge(ExactObjectRevision original) throws IOException;
        ExactObjectRevision acknowledged() throws IOException;
        Verified confirm(ExactObjectRevision original, String observedSha256) throws IOException;
    }

    /** Pure local validation before the host allocates its exact original object slot. */
    public static Intent preflight(ObjectStoreAccessor accessor, ObjectLocation location,
            String relativePath, long sizeBytes, String expectedSha256) {
        var intent = new Intent(location.exactTarget(relativePath, sizeBytes), expectedSha256);
        requireLocalTarget(accessor, location, relativePath, intent.target());
        if (!accessor.supportsReservedPut(location)
                || !intent.target().equals(requireWritableTarget(accessor, location, relativePath, sizeBytes))) {
            throw new IllegalArgumentException("Original reservation differs from its admitted write route");
        }
        return intent;
    }

    /** Pure provider validation used before a format-owned original object slot is allocated. */
    public static ExactObjectRevision.Target requireWritableTarget(ObjectStoreAccessor accessor,
            ObjectLocation location, String relativePath, long sizeBytes) {
        var target = location.exactTarget(relativePath, sizeBytes);
        requireLocalTarget(accessor, location, relativePath, target);
        if (!target.equals(accessor.requireReservedPutTarget(location, relativePath, sizeBytes))) {
            throw new IllegalArgumentException("Original reservation differs from its admitted write route");
        }
        return target;
    }

    /**
     * Physical original PUT for existing format-owned, durably initiated slots. Its caller retains
     * the original ACK before any subsequent provider or catalog operation. No durable START,
     * confirmation, publication or retry is performed here. The input remains borrowed.
     */
    public static ExactObjectRevision putOriginal(ObjectStoreAccessor accessor, ObjectLocation location,
            String relativePath, ExactObjectRevision.Target target, InputStream input, String contentType)
            throws IOException {
        Objects.requireNonNull(target, "target");
        if (!target.equals(requireWritableTarget(accessor, location, relativePath, target.sizeBytes()))) {
            throw new IllegalArgumentException("Durable reservation differs from its intended object");
        }
        var window = new ExactUploadStream(input, target.sizeBytes());
        var original = accessor.putReservedRevision(location, relativePath, window, target.sizeBytes(), contentType);
        window.requireConsumed();
        requireOriginal(target, original);
        return original;
    }

    /** Same one-shot original target/window/receipt, with one actual provider deadline. */
    public static ExactObjectRevision putOriginal(ObjectStoreAccessor accessor, ObjectLocation location,
            String relativePath, ExactObjectRevision.Target target, InputStream input, String contentType,
            Duration maxIo) throws IOException {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(maxIo, "original provider deadline");
        if (maxIo.isZero() || maxIo.isNegative()
                || !target.equals(requireWritableTarget(accessor, location, relativePath, target.sizeBytes()))) {
            throw new IllegalArgumentException("Durable reservation differs from its intended object or deadline");
        }
        var window = new ExactUploadStream(input, target.sizeBytes());
        var original = accessor.putReservedRevision(location, relativePath, window, target.sizeBytes(),
                contentType, maxIo);
        window.requireConsumed();
        requireOriginal(target, original);
        return original;
    }

    /**
     * Positive, bounded historical content observation of an already acknowledged object.
     * Format-specific durable confirmation remains with the caller; no new PUT is possible.
     */
    public static Verified verifyOriginal(ObjectStoreAccessor accessor, ObjectLocation location,
            String relativePath, Intent intent, ExactObjectRevision original, Runnable checkpoint) throws IOException {
        return verifyOriginal(accessor, location, relativePath, intent, original, ignored -> {}, checkpoint);
    }

    /** Original readback with the caller's already owned cumulative physical range budget. */
    public static Verified verifyOriginal(ObjectStoreAccessor accessor, ObjectLocation location,
            String relativePath, Intent intent, ExactObjectRevision original, LongConsumer reserveRead,
            Runnable checkpoint) throws IOException {
        requireLocalTarget(accessor, location, relativePath, intent.target());
        requireOriginal(intent.target(), original);
        String observed = ExactObjectRangeTransfer.digestReservedRevision(accessor, location, original, relativePath,
                ExactObjectRangeTransfer.MAX_RANGE_BYTES, reserveRead, checkpoint);
        if (!Sha256Digests.equalSha256(intent.sha256(), observed)) {
            throw new IOException("Reserved object bytes differ from the original expected content");
        }
        return new Verified(original, observed);
    }

    /**
     * One synchronous original PUT, durable ACK, then independent original-version verification.
     * The borrowed input is never replayed or closed by this transfer. The host must not attach a
     * new reservation to a previously attempted key if an outcome is unknown.
     */
    public static Verified submit(ObjectStoreAccessor accessor, ObjectLocation location, String relativePath,
            OriginalReservation reservation, InputStream input, String contentType) throws IOException {
        var intent = Objects.requireNonNull(reservation.intent(), "reservation intent");
        return submitOriginal(accessor, location, relativePath, reservation, input, contentType, intent, ignored -> {});
    }

    private static Verified submitOriginal(ObjectStoreAccessor accessor, ObjectLocation location, String relativePath,
            OriginalReservation reservation, InputStream input, String contentType, Intent intent,
            LongConsumer readBytes) throws IOException {
        Objects.requireNonNull(input, "input");
        var target = intent.target();
        if (!intent.equals(preflight(accessor, location, relativePath, target.sizeBytes(), intent.sha256()))) {
            throw new IllegalArgumentException("Durable reservation differs from its intended object");
        }
        reservation.requireCurrent();
        if (!intent.equals(reservation.intent())) {
            throw new IOException("Host changed the original reservation before submission");
        }
        reservation.start();
        var original = putOriginal(accessor, location, relativePath, target, input, contentType);
        // Never substitute a later HEAD, or perform more provider I/O before preserving this ACK.
        reservation.acknowledge(original);
        var recorded = reservation.acknowledged();
        if (!original.equals(recorded)) {
            throw new IOException("Host did not retain the original acknowledged revision");
        }
        return verify(accessor, location, relativePath, reservation, intent, recorded, readBytes);
    }

    /**
     * Streams one frozen SDK member or local spool using its already open, exclusively borrowed
     * handle. No path is reopened and no whole-member array is created. The host must keep the
     * handle immutable and alive until this call joins. Neither preflight nor the local member
     * digest substitutes for an original provider acknowledgement and versioned readback.
     */
    public static Verified submitPrepared(ObjectStoreAccessor accessor, ObjectLocation location, String relativePath,
            OriginalReservation reservation, SeekableByteChannel source, String contentType) throws IOException {
        return submitPrepared(accessor, location, relativePath, reservation, source, contentType, ignored -> {});
    }

    /** Submit one prepared object and charge independent exact readback to the caller's existing physical budget. */
    public static Verified submitPrepared(ObjectStoreAccessor accessor, ObjectLocation location, String relativePath,
            OriginalReservation reservation, SeekableByteChannel source, String contentType, LongConsumer readBytes)
            throws IOException {
        Objects.requireNonNull(readBytes, "readback budget");
        Objects.requireNonNull(source, "prepared source");
        var intent = Objects.requireNonNull(reservation.intent(), "reservation intent");
        reservation.requireCurrent();
        if (!intent.equals(preflight(accessor, location, relativePath, intent.target().sizeBytes(), intent.sha256()))) {
            throw new IllegalArgumentException("Prepared source differs from its reserved route");
        }
        var input = new PreparedMemberInput(source, intent.target().sizeBytes(), reservation::requireCurrent);
        var digest = Sha256Digests.sha256();
        var scratch = new byte[(int) Math.min(Math.max(1, intent.target().sizeBytes()), PREPARED_MEMBER_WINDOW_BYTES)];
        for (int count; (count = input.read(scratch)) != -1;) digest.update(scratch, 0, count);
        if (!Sha256Digests.equalSha256(intent.sha256(), HexFormat.of().formatHex(digest.digest()))) {
            throw new IOException("Prepared source differs from the original reserved content");
        }
        input.rewind();
        return submitOriginal(accessor, location, relativePath, reservation, input, contentType, intent, readBytes);
    }

    /** The provider cannot enlarge a frozen member read, even if it supplies a very large buffer. */
    private static final class PreparedMemberInput extends InputStream {
        private final SeekableByteChannel source;
        private final long size;
        private final Runnable checkpoint;
        private final byte[] single = new byte[1];
        private long remaining;

        PreparedMemberInput(SeekableByteChannel source, long size, Runnable checkpoint) throws IOException {
            this.source = source;
            this.size = size;
            this.checkpoint = checkpoint;
            rewind();
        }

        void rewind() throws IOException {
            checkpoint.run();
            if (source.size() != size) throw new IOException("Prepared source length differs from its reservation");
            source.position(0);
            remaining = size;
        }

        @Override
        public int read(byte[] target, int offset, int length) throws IOException {
            Objects.checkFromIndexSize(offset, length, target.length);
            if (length == 0) return 0;
            if (remaining == 0) return -1;
            checkpoint.run();
            int maximum = (int) Math.min(Math.min(length, PREPARED_MEMBER_WINDOW_BYTES), remaining);
            var window = ByteBuffer.wrap(target, offset, maximum).slice();
            int actual = source.read(window);
            if (actual <= 0 || actual != window.position() || actual > maximum) {
                throw new IOException("Prepared source did not supply the requested bounded bytes");
            }
            remaining -= actual;
            return actual;
        }

        @Override
        public int read() throws IOException {
            return read(single, 0, 1) < 0 ? -1 : Byte.toUnsignedInt(single[0]);
        }
    }

    /** Reverify an existing durable ACK after a restart. No write preflight or PUT is performed. */
    public static Verified recoverAcknowledged(ObjectStoreAccessor accessor, ObjectLocation location,
            String relativePath, OriginalReservation reservation) throws IOException {
        return recoverAcknowledged(accessor, location, relativePath, reservation, ignored -> {});
    }

    /** Reverify only the same durable ACK, charging each actual range to the original caller's budget. */
    public static Verified recoverAcknowledged(ObjectStoreAccessor accessor, ObjectLocation location,
            String relativePath, OriginalReservation reservation, LongConsumer readBytes) throws IOException {
        Objects.requireNonNull(readBytes, "readback budget");
        var intent = Objects.requireNonNull(reservation.intent(), "reservation intent");
        requireLocalTarget(accessor, location, relativePath, intent.target());
        reservation.requireCurrent();
        return verify(accessor, location, relativePath, reservation, intent, reservation.acknowledged(), readBytes);
    }

    private static Verified verify(ObjectStoreAccessor accessor, ObjectLocation location, String relativePath,
            OriginalReservation reservation, Intent intent, ExactObjectRevision recorded, LongConsumer readBytes)
            throws IOException {
        requireLocalTarget(accessor, location, relativePath, intent.target());
        requireOriginal(intent.target(), recorded);
        if (!intent.equals(reservation.intent())) {
            throw new IOException("Host changed the original reservation during transfer");
        }
        var expected = verifyOriginal(accessor, location, relativePath, intent, recorded, readBytes,
                reservation::requireCurrent);
        reservation.requireCurrent();
        if (!expected.equals(reservation.confirm(recorded, expected.sha256()))) {
            throw new IOException("Host changed the verified original revision");
        }
        return expected;
    }

    private static void requireLocalTarget(ObjectStoreAccessor accessor, ObjectLocation location,
            String relativePath, ExactObjectRevision.Target target) {
        if (!accessor.supportsExactVersionReads() || accessor.storageType() != location.profile().type()
                || !target.equals(location.exactTarget(relativePath, target.sizeBytes()))) {
            throw new IllegalArgumentException("Durable reservation differs from the original storage route");
        }
    }

    private static void requireOriginal(ExactObjectRevision.Target target, ExactObjectRevision original)
            throws IOException {
        if (original == null || !target.acknowledged(original.versionId()).equals(original)) {
            throw new IOException("Original provider acknowledgment differs from the reserved target");
        }
    }
}
