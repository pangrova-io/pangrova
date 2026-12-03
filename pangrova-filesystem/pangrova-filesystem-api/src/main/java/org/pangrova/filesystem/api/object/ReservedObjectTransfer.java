package org.pangrova.filesystem.api.object;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;

/**
 * Provider-neutral physical transfer of an already allocated, never-reused object reservation.
 * Only the host's durable authority can allocate, start, acknowledge or confirm the reservation.
 * In particular, a generation page is not a table-write reservation. This class owns neither
 * domain's persistent state, publication, retries, credential leases or reclamation.
 */
@Internal
public final class ReservedObjectTransfer {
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
        requireLocalTarget(accessor, location, relativePath, intent);
        if (!accessor.supportsReservedPut(location)
                || !intent.target().equals(accessor.requireReservedPutTarget(location, relativePath, sizeBytes))) {
            throw new IllegalArgumentException("Original reservation differs from its admitted write route");
        }
        return intent;
    }

    /**
     * One synchronous original PUT, durable ACK, then independent original-version verification.
     * The borrowed input is never replayed or closed by this transfer. The host must not attach a
     * new reservation to a previously attempted key if an outcome is unknown.
     */
    public static Verified submit(ObjectStoreAccessor accessor, ObjectLocation location, String relativePath,
            OriginalReservation reservation, InputStream input, String contentType) throws IOException {
        Objects.requireNonNull(input, "input");
        var intent = Objects.requireNonNull(reservation.intent(), "reservation intent");
        var target = intent.target();
        if (!intent.equals(preflight(accessor, location, relativePath, target.sizeBytes(), intent.sha256()))) {
            throw new IllegalArgumentException("Durable reservation differs from its intended object");
        }
        reservation.requireCurrent();
        reservation.start();
        var original = accessor.putReservedRevision(location, relativePath, input, target.sizeBytes(), contentType);
        requireOriginal(intent, original);
        // Never substitute a later HEAD, or perform more provider I/O before preserving this ACK.
        reservation.acknowledge(original);
        var recorded = reservation.acknowledged();
        if (!original.equals(recorded)) {
            throw new IOException("Host did not retain the original acknowledged revision");
        }
        return verify(accessor, location, relativePath, reservation, intent, recorded);
    }

    /** Reverify an existing durable ACK after a restart. No write preflight or PUT is performed. */
    public static Verified recoverAcknowledged(ObjectStoreAccessor accessor, ObjectLocation location,
            String relativePath, OriginalReservation reservation) throws IOException {
        var intent = Objects.requireNonNull(reservation.intent(), "reservation intent");
        requireLocalTarget(accessor, location, relativePath, intent);
        reservation.requireCurrent();
        return verify(accessor, location, relativePath, reservation, intent, reservation.acknowledged());
    }

    private static Verified verify(ObjectStoreAccessor accessor, ObjectLocation location, String relativePath,
            OriginalReservation reservation, Intent intent, ExactObjectRevision recorded) throws IOException {
        requireLocalTarget(accessor, location, relativePath, intent);
        requireOriginal(intent, recorded);
        if (!intent.equals(reservation.intent())) {
            throw new IOException("Host changed the original reservation during transfer");
        }
        String observed = ExactObjectRangeTransfer.digestReservedRevision(accessor, location, recorded, relativePath,
                intent.target().sizeBytes(), reservation::requireCurrent);
        if (!Sha256Digests.equalSha256(intent.sha256(), observed)) {
            throw new IOException("Reserved object bytes differ from the original expected content");
        }
        var expected = new Verified(recorded, observed);
        reservation.requireCurrent();
        if (!expected.equals(reservation.confirm(recorded, observed))) {
            throw new IOException("Host changed the verified original revision");
        }
        return expected;
    }

    private static void requireLocalTarget(ObjectStoreAccessor accessor, ObjectLocation location,
            String relativePath, Intent intent) {
        if (!accessor.supportsExactVersionReads() || accessor.storageType() != location.profile().type()
                || !intent.target().equals(location.exactTarget(relativePath, intent.target().sizeBytes()))) {
            throw new IllegalArgumentException("Durable reservation differs from the original storage route");
        }
    }

    private static void requireOriginal(Intent intent, ExactObjectRevision original) throws IOException {
        if (original == null || !intent.target().acknowledged(original.versionId()).equals(original)) {
            throw new IOException("Original provider acknowledgment differs from the reserved target");
        }
    }
}
