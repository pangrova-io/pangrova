package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetPhysicalManifest;
import org.pangrova.ai.control.feature.DatasetPhysicalPageCodec;
import org.pangrova.common.api.annotation.Internal;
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

/**
 * Physical immutable page objects for the original Dataset Store. This transfers bytes only;
 * a durable original owner must allocate the reservation, prove the plan and publish the
 * selected directory root. A page reference is not an authorization, hold or retirement grant.
 */
@Internal
public final class DatasetPhysicalPageObjects {
    private static final String CONTENT_TYPE = "application/json";

    private DatasetPhysicalPageObjects() {}

    /** Exact immutable directory-entry identity, distinct from object-content integrity. */
    public record PageIdentity(String planSha256, int ordinal, String previousMemberId, String lastMemberId,
            int memberCount, String pageSha256) {
        public PageIdentity {
            if (!Sha256Digests.isSha256Hex(planSha256) || !Sha256Digests.isSha256Hex(pageSha256)
                    || ordinal < 0 || ordinal >= DatasetPhysicalManifest.MAX_ROOT_MEMBERS
                    || previousMemberId == null || (ordinal == 0) != previousMemberId.isEmpty()
                    || (!previousMemberId.isEmpty() && !Sha256Digests.isSha256Hex(previousMemberId))
                    || !Sha256Digests.isSha256Hex(lastMemberId)
                    || previousMemberId.compareTo(lastMemberId) >= 0
                    || memberCount <= 0 || memberCount > DatasetPhysicalManifest.MAX_PAGE_MEMBERS) {
                throw new IllegalArgumentException("Invalid physical page directory identity");
            }
        }

        public static PageIdentity of(DatasetPhysicalManifest.Page page) {
            return new PageIdentity(page.planSha256(), page.ordinal(), page.previousMemberId(),
                    page.lastMemberId(), page.members().size(), page.pageSha256());
        }
    }

    /** Candidate typed immutable object reference. The original Store still owns its root CAS. */
    public record PageReference(PageIdentity identity, ExactObjectRevision revision, String contentSha256) {
        public PageReference {
            Objects.requireNonNull(identity, "original page identity");
            Objects.requireNonNull(revision, "exact provider revision");
            if (revision.sizeBytes() <= 0
                    || revision.sizeBytes() > DatasetPhysicalPageCodec.MAX_IMMUTABLE_OBJECT_BYTES
                    || !Sha256Digests.isSha256Hex(contentSha256)) {
                throw new IllegalArgumentException("Invalid immutable physical page object receipt");
            }
        }
    }

    /** A single bounded, canonical byte sequence frozen before the actual owner allocates a unique slot. */
    public static Prepared prepare(DatasetPhysicalManifest.Page page) throws IOException {
        return new Prepared(PageIdentity.of(page), DatasetPhysicalPageCodec.writeImmutablePage(page));
    }

    public static final class Prepared {
        private final PageIdentity identity;
        private final byte[] bytes;
        private final String contentSha256;

        private Prepared(PageIdentity identity, byte[] bytes) {
            this.identity = identity;
            this.bytes = bytes;
            contentSha256 = Sha256Digests.sha256Hex(bytes);
        }

        public PageIdentity identity() { return identity; }
        public long sizeBytes() { return bytes.length; }
        public String contentSha256() { return contentSha256; }

        /** The original owner uses this expected target/digest before allocating its unique slot. */
        public ReservedObjectTransfer.Intent preflight(ObjectStoreAccessor accessor, ObjectLocation location,
                String relativePath) {
            return ReservedObjectTransfer.preflight(accessor, location, relativePath, sizeBytes(), contentSha256);
        }

        /**
         * Submit using the actual domain owner's durable one-shot START/ACK/confirm contract only.
         * Account the complete bounded verification before submission; uncertainty keeps the charge
         * and reservation, never issues another PUT or selects latest.
         */
        public PageReference submit(ObjectStoreAccessor accessor, ObjectLocation location, String relativePath,
                ReservedObjectTransfer.OriginalReservation reservation, LongConsumer reserveReadback)
                throws IOException {
            var original = requireReservation(location, relativePath, reservation);
            if (!original.equals(preflight(accessor, location, relativePath))) {
                throw new IllegalArgumentException("Original immutable page reservation differs from writable route");
            }
            reservation.requireCurrent();
            Objects.requireNonNull(reserveReadback, "original readback budget").accept(sizeBytes());
            reservation.requireCurrent();
            requireReservation(location, relativePath, reservation);
            var verified = ReservedObjectTransfer.submit(accessor, location, relativePath, reservation,
                    new ByteArrayInputStream(bytes), CONTENT_TYPE);
            return reference(original, verified);
        }

        /** Verification only after the original durable ACK; never submits a PUT or resolves latest. */
        public PageReference recoverAcknowledged(ObjectStoreAccessor accessor, ObjectLocation location,
                String relativePath, ReservedObjectTransfer.OriginalReservation reservation,
                LongConsumer reserveReadback) throws IOException {
            var original = requireReservation(location, relativePath, reservation);
            var verified = ReservedObjectTransfer.recoverAcknowledged(accessor, location, relativePath, reservation,
                    reserveReadback);
            return reference(original, verified);
        }

        private ReservedObjectTransfer.Intent requireReservation(ObjectLocation location, String relativePath,
                ReservedObjectTransfer.OriginalReservation reservation) {
            var expected = new ReservedObjectTransfer.Intent(location.exactTarget(relativePath, sizeBytes()),
                    contentSha256);
            if (!expected.equals(reservation.intent())) {
                throw new IllegalArgumentException("Original immutable page reservation differs from its frozen bytes");
            }
            return expected;
        }

        private PageReference reference(ReservedObjectTransfer.Intent expected, ReservedObjectTransfer.Verified result)
                throws IOException {
            var revision = result.revision();
            if (!expected.target().acknowledged(revision.versionId()).equals(revision)
                    || !Sha256Digests.equalSha256(contentSha256, result.sha256())) {
                throw new IOException("Verified immutable page differs from original reservation");
            }
            return new PageReference(identity, revision, contentSha256);
        }
    }

    /**
     * Read one already-authorized, authenticated directory entry. Original scope and live budget
     * precede provider entry. Returned page still requires the original Store's source/plan proof.
     */
    public static DatasetPhysicalManifest.Page read(ObjectStoreAccessor accessor, ObjectLocation location,
            PageReference reference, LongConsumer reserveRead, Runnable requireCurrent) throws IOException {
        Objects.requireNonNull(reference, "original page reference");
        Objects.requireNonNull(reserveRead, "original read budget");
        Objects.requireNonNull(requireCurrent, "original owner checkpoint");
        var revision = reference.revision();
        location.requireRevisionPath(accessor.storageType(), revision);
        if (!accessor.supportsExactVersionReads()) {
            throw new IllegalArgumentException("Exact immutable page version reads are unavailable");
        }
        requireCurrent.run();
        reserveRead.accept(revision.sizeBytes());
        requireCurrent.run();
        byte[] bytes = ExactObjectRangeTransfer.readVerified(accessor, location, revision, reference.contentSha256(),
                DatasetPhysicalPageCodec.MAX_IMMUTABLE_OBJECT_BYTES, requireCurrent);
        var page = DatasetPhysicalPageCodec.readImmutablePage(bytes, revision.sizeBytes(),
                reference.contentSha256(), reference.identity().pageSha256());
        if (!PageIdentity.of(page).equals(reference.identity())) {
            throw new IOException("Immutable physical page differs from its exact directory entry");
        }
        requireCurrent.run();
        return page;
    }
}
