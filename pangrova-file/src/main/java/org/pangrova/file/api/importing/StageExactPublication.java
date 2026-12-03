package org.pangrova.file.api.importing;

import org.pangrova.file.api.enums.StageTransferKind;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.RelativeObjectPath;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.importing.StageImportManifest.CopyReceipt;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

/** Private Stage exact publication: original typed ACK and historical readback, not a FILE reference. */
@Internal
public final class StageExactPublication {
    // Same exclusive single-object boundary as the existing Stage preparation. Multipart is a separate cohort.
    public static final long MAX_SINGLE_OBJECT_BYTES = 8L * 1024 * 1024 - 1;
    private static final long RANGE_BYTES = 1024 * 1024;
    private static final int BUFFER_BYTES = 64 * 1024;

    private StageExactPublication() {}

    /** A Worker-proposed, provider-validated target, not a reservation or write authority. */
    public record ReservationCandidate(UUID publicationId, CopyReceipt content, ExactObjectRevision.Target target) {
        public ReservationCandidate {
            Objects.requireNonNull(publicationId);
            requireTarget(content, target, StageTransferKind.SINGLE);
        }

        /** Propose a fresh canonical target only after the actual provider's pure preflight. */
        public static ReservationCandidate prepare(ObjectStoreAccessor accessor, ObjectLocation destination,
                CopyReceipt content) {
            var id = UUID.randomUUID();
            var target = accessor.requireReservedPutTarget(destination, publicationPath(id, content),
                    content.object().size());
            return new ReservationCandidate(id, content, target);
        }

        /** The retaining authority independently verifies the exact configured destination. */
        public Reservation requireRoute(ObjectLocation destination) {
            String relativePath = publicationPath(publicationId, content);
            if (!destination.exactTarget(relativePath, content.object().size()).equals(target)) {
                throw new IllegalArgumentException("Stage candidate differs from configured physical route");
            }
            return new Reservation(publicationId, content, relativePath, target);
        }

    }

    /** The one canonical relative target used by both single and multipart publication. */
    public static String publicationPath(UUID id, CopyReceipt content) {
        return "publications/" + content.object().tenantScope() + "/" + Objects.requireNonNull(id);
    }

    /** An actual new durable reservation, issued exactly once before payload I/O. */
    public record Reservation(UUID publicationId, CopyReceipt content, String relativePath,
                              ExactObjectRevision.Target target, StageTransferKind transferKind) {
        public Reservation(UUID publicationId, CopyReceipt content, String relativePath,
                ExactObjectRevision.Target target) {
            this(publicationId, content, relativePath, target, StageTransferKind.SINGLE);
        }

        public Reservation {
            Objects.requireNonNull(publicationId);
            RelativeObjectPath.require(relativePath);
            requireTarget(content, target, transferKind);
        }
    }

    private static void requireTarget(CopyReceipt content, ExactObjectRevision.Target target, StageTransferKind kind) {
        Objects.requireNonNull(content);
        Objects.requireNonNull(target);
        Objects.requireNonNull(kind);
        if (target.sizeBytes() != content.object().size()
                || !Sha256Digests.equalSha256(target.scopeSha256(), content.backendSha256())
                || (kind == StageTransferKind.SINGLE && target.sizeBytes() > MAX_SINGLE_OBJECT_BYTES)
                || (kind == StageTransferKind.MULTIPART && (target.sizeBytes() <= MAX_SINGLE_OBJECT_BYTES
                    || target.sizeBytes() > StageExactMultipartPublication.MAX_BYTES))) {
            throw new IllegalArgumentException("Stage exact target differs from prepared content/backend");
        }
    }

    /** An immutable selected physical object, still private until every managed-reference reader is qualified. */
    public record Selection(UUID publicationId, BlobObjectId object, String backendSha256,
                            ExactObjectRevision revision) {
        public Selection {
            Objects.requireNonNull(publicationId);
            Objects.requireNonNull(object);
            Objects.requireNonNull(revision);
            if (object.size() != revision.sizeBytes()
                    || !Sha256Digests.equalSha256(revision.scopeSha256(), backendSha256)) {
                throw new IllegalArgumentException("Selected Stage revision differs from content/backend");
            }
        }
    }

    /** Original acknowledgement obtained by this physical publisher; cannot be constructed from current HEAD. */
    public static final class OriginalAcknowledgement {
        private final Reservation reservation;
        private final ExactObjectRevision revision;

        private OriginalAcknowledgement(Reservation reservation, ExactObjectRevision revision) {
            if (!reservation.target().acknowledged(revision.versionId()).equals(revision)) {
                throw new IllegalArgumentException("Original Stage acknowledgement differs from reserved target");
            }
            this.reservation = reservation;
            this.revision = revision;
        }

        public Reservation reservation() { return reservation; }
        public ExactObjectRevision revision() { return revision; }
    }

    /** Positive content verification produced only after reading the acknowledged historical generation. */
    public static final class VerifiedReadback {
        private final OriginalAcknowledgement acknowledged;
        private final String sha256;

        private VerifiedReadback(OriginalAcknowledgement acknowledged, String sha256) {
            this.acknowledged = acknowledged;
            this.sha256 = sha256;
        }

        public OriginalAcknowledgement acknowledged() { return acknowledged; }
        public String sha256() { return sha256; }
    }

    /** Bound to the original live Stage nonce and current durable execution owner by the persistence authority. */
    public interface Authority {
        /** The actual producer has validated the proposed target before durable reservation. */
        Reservation reserve(ReservationCandidate candidate);
        void acknowledge(OriginalAcknowledgement acknowledgement);

        /** Retains a joined original response, without advancing any active publication state. */
        default void retainLate(OriginalAcknowledgement acknowledgement) {}

        Selection select(VerifiedReadback verification);
    }

    /**
     * Receiver for the authenticated internal single PUT channel. Every command requires the
     * exact current, redeemed, originally issued task and its persisted reservation.
     * There is deliberately no late receipt or task completion operation here.
     */
    public interface ActiveReceiver {
        Reservation reserveActive(ReservationCandidate candidate);
        void acknowledgeActive(ReservationCandidate candidate, ExactObjectRevision revision);
        Selection selectActive(ReservationCandidate candidate, ExactObjectRevision revision, String verifiedSha256);
    }

    /** Existing task budget supplied by the real owner, not a new independent transfer quota. */
    public interface Admission {
        void checkpoint();
        void reserveWrite(long bytes);
        void reserveRead(long bytes);
    }

    /** Executes one already staged, trusted private source attempt. No retry reuses a physical reservation. */
    public static Selection publish(Authority authority, ObjectStoreAccessor accessor, ObjectLocation destination,
            CopyReceipt content, Path draft, Admission admission) throws IOException {
        Objects.requireNonNull(authority);
        Objects.requireNonNull(admission);
        if (!accessor.supportsExactVersionReads() || accessor.storageType() != destination.profile().type()
                || !accessor.supportsReservedPut(destination)
                || !Sha256Digests.equalSha256(content.backendSha256(), destination.revisionScopeSha256())
                || content.object().size() > MAX_SINGLE_OBJECT_BYTES) {
            throw new IllegalArgumentException("Stage exact publication backend or single-object size is unqualified");
        }
        var attrs = Files.readAttributes(draft, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!attrs.isRegularFile() || attrs.size() != content.object().size()) {
            throw new IOException("Stage draft differs from prepared content length");
        }
        admission.checkpoint();
        var candidate = ReservationCandidate.prepare(accessor, destination, content);
        var reservation = authority.reserve(candidate);
        if (!candidate.requireRoute(destination).equals(reservation)) {
            throw new IllegalArgumentException("Stage reservation differs from the validated provider target");
        }
        var acknowledged = put(authority, accessor, destination, reservation, draft, admission);
        var observed = verify(accessor, destination, acknowledged, admission, RANGE_BYTES);
        admission.checkpoint();
        return requireSelected(accessor, destination, observed, authority.select(observed), admission);
    }

    private static OriginalAcknowledgement put(Authority authority, ObjectStoreAccessor accessor,
            ObjectLocation destination, Reservation reservation, Path draft, Admission admission) throws IOException {
        OriginalAcknowledgement acknowledgement;
        try (var input = Files.newInputStream(draft, LinkOption.NOFOLLOW_LINKS)) {
            admission.checkpoint();
            admission.reserveWrite(reservation.target().sizeBytes());
            admission.checkpoint();
            var original = accessor.putReservedRevision(destination, reservation.relativePath(), input,
                    reservation.target().sizeBytes(), "application/octet-stream");
            acknowledgement = new OriginalAcknowledgement(reservation, original);
        }
        // Only after the real synchronous SDK response and our owned input have joined.
        retainIfPersistenceFails(() -> authority.acknowledge(acknowledgement),
                () -> authority.retainLate(acknowledgement));
        return acknowledgement;
    }

    /** Preserve the original live-fence failure; a receipt-only observation never permits subsequent I/O. */
    static void retainIfPersistenceFails(Runnable persist, Runnable retain) {
        try {
            persist.run();
        } catch (RuntimeException failure) {
            try {
                retain.run();
            } catch (RuntimeException retentionFailure) {
                if (retentionFailure != failure) failure.addSuppressed(retentionFailure);
            }
            throw failure;
        }
    }

    /** Only producers in this package turn an original response or durable original ACK into this type. */
    static OriginalAcknowledgement original(Reservation reservation, ExactObjectRevision revision) {
        return new OriginalAcknowledgement(reservation, revision);
    }

    static VerifiedReadback verify(ObjectStoreAccessor accessor, ObjectLocation destination,
            OriginalAcknowledgement acknowledged, Admission admission, long rangeBytes) throws IOException {
        var revision = acknowledged.revision();
        requireReservedStat(accessor, destination, revision, admission);
        var digest = Sha256Digests.sha256();
        byte[] buffer = new byte[BUFFER_BYTES];
        for (long offset = 0; offset < revision.sizeBytes();) {
            long length = Math.min(rangeBytes, revision.sizeBytes() - offset);
            admission.checkpoint();
            admission.reserveRead(length);
            admission.checkpoint();
            try (var input = accessor.openRevisionRange(destination, revision, offset, length)) {
                digestRange(input, length, buffer, digest, admission);
            }
            offset += length;
        }
        String actual = HexFormat.of().formatHex(digest.digest());
        if (!Sha256Digests.equalSha256(actual, acknowledged.reservation().content().object().checksum())) {
            throw new IOException("Stage exact readback differs from prepared SHA-256");
        }
        return new VerifiedReadback(acknowledged, actual);
    }

    /**
     * The authority returns the immutable retained CAS winner, which may be a different publication.
     * Its original content readback is durable, but the previous candidate's current stat cannot
     * establish that the selected historical revision is still available. Do not consult latest,
     * re-upload, or duplicate a full content scan for an immutable, independently verified winner.
     */
    static Selection requireSelected(ObjectStoreAccessor accessor, ObjectLocation destination,
            VerifiedReadback candidate, Selection selected, Admission admission) throws IOException {
        var acknowledged = candidate.acknowledged();
        var reservation = acknowledged.reservation();
        if (!selected.object().equals(reservation.content().object())
                || !Sha256Digests.equalSha256(selected.backendSha256(), reservation.content().backendSha256())) {
            throw new IllegalStateException("Selected Stage content changed");
        }
        admission.checkpoint();
        if (selected.publicationId().equals(reservation.publicationId())) {
            if (!selected.revision().equals(acknowledged.revision())) {
                throw new IllegalStateException("Selected Stage publication differs from its original ACK");
            }
        } else {
            requireReservedStat(accessor, destination, selected.revision(), admission);
        }
        return selected;
    }

    private static void requireReservedStat(ObjectStoreAccessor accessor, ObjectLocation destination,
            ExactObjectRevision revision, Admission admission) throws IOException {
        admission.checkpoint();
        String path = destination.requireRevisionPath(accessor.storageType(), revision);
        var stat = accessor.statReservedRevision(destination, revision);
        if (!path.equals(stat.path()) || !revision.versionId().equals(stat.immutableVersionId())
                || revision.sizeBytes() != stat.size()) {
            throw new IOException("Stage exact readback metadata differs from original ACK");
        }
        admission.checkpoint();
    }

    private static void digestRange(InputStream input, long length, byte[] buffer,
            java.security.MessageDigest digest, Admission admission) throws IOException {
        long remaining = length;
        while (remaining > 0) {
            admission.checkpoint();
            int count = input.read(buffer, 0, (int) Math.min(buffer.length, remaining));
            admission.checkpoint();
            if (count <= 0) throw new IOException("Stage exact readback range ended prematurely");
            digest.update(buffer, 0, count);
            remaining -= count;
        }
        admission.checkpoint();
        if (input.read() != -1) throw new IOException("Stage exact readback range exceeded its admitted length");
        admission.checkpoint();
    }
}
