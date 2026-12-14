package org.pangrova.file.api.importing;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.charset.StandardCharsets;
import java.security.DigestInputStream;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.zip.CRC32;
import java.util.zip.CheckedInputStream;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.importing.StageExactPublication.Admission;
import org.pangrova.file.api.importing.StageExactPublication.OriginalAcknowledgement;
import org.pangrova.file.api.importing.StageExactPublication.Reservation;
import org.pangrova.file.api.importing.StageExactPublication.Selection;
import org.pangrova.file.api.importing.enums.StageTransferKind;
import org.pangrova.file.api.importing.StageExactPublication.VerifiedReadback;
import org.pangrova.file.api.importing.StageImportManifest.CopyReceipt;
import org.pangrova.filesystem.api.object.ExactUploadStream;
import org.pangrova.filesystem.api.object.MultipartPartManifest;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.filesystem.api.object.UploadedPart;

/** Private large Stage publication using the same exact content roots and current execution authority. */
@Internal
public final class StageExactMultipartPublication {
    public static final long MAX_BYTES = 5L * 1024 * 1024 * 1024 * 1024;
    private static final long DEFAULT_PART_BYTES = 8L * 1024 * 1024;
    private static final int MAX_PARTS = 10_000;
    private static final long READ_WINDOW_BYTES = 64L * 1024 * 1024;
    public static final int MAX_PAGE_ITEMS = 128;
    // Below the existing 64 KiB internal response limit, including conservative JSON escaping.
    private static final int MAX_PAGE_BYTES = 48 * 1024;
    private static final int MAX_ETAG_BYTES = 1024;
    private static final int PAGE_OVERHEAD_BYTES = 512;
    private static final int PART_OVERHEAD_BYTES = 128;
    private static final int MAX_JSON_ESCAPE_BYTES = 6;

    private StageExactMultipartPublication() {}

    /** Canonical immutable layout, independent of transport timing or replacement owner. */
    public record Plan(long sizeBytes, long partBytes, int partCount) {
        public Plan {
            if (sizeBytes <= StageExactPublication.MAX_SINGLE_OBJECT_BYTES || sizeBytes > MAX_BYTES
                    || partBytes != canonicalPartBytes(sizeBytes)
                    || partCount != (sizeBytes + partBytes - 1) / partBytes || partCount > MAX_PARTS) {
                throw new IllegalArgumentException("Invalid exact Stage multipart plan");
            }
        }

        /** Derive the same canonical byte windows for every owner. */
        public static Plan of(long sizeBytes) {
            if (sizeBytes <= StageExactPublication.MAX_SINGLE_OBJECT_BYTES || sizeBytes > MAX_BYTES) {
                throw new IllegalArgumentException("Stage multipart size is outside the qualified plan");
            }
            long partBytes = canonicalPartBytes(sizeBytes);
            return new Plan(sizeBytes, partBytes, Math.toIntExact((sizeBytes + partBytes - 1) / partBytes));
        }

        private static long canonicalPartBytes(long size) {
            return Math.max(DEFAULT_PART_BYTES, 1 + (size - 1) / MAX_PARTS);
        }

        /** Return one exact planned byte window. */
        public Part part(int number) {
            if (number < 1 || number > partCount) {
                throw new IllegalArgumentException("Stage multipart part is outside its deterministic plan");
            }
            long offset = (number - 1L) * partBytes;
            return new Part(number, offset, Math.min(partBytes, sizeBytes - offset));
        }
    }

    public record Part(int number, long offset, long length) {}

    /**
     * Fresh initiation intent, or original known receipts under a new proved custodian.
     * A pending/unknown issue is deliberately not representable as a resumable state.
     */
    public record State(Reservation reservation, Plan plan, Optional<ReservedMultipartUpload> upload,
                        int acknowledgedPartCount, Optional<ExactObjectRevision> completed) {
        public State {
            Objects.requireNonNull(reservation);
            Objects.requireNonNull(plan);
            Objects.requireNonNull(upload);
            Objects.requireNonNull(completed);
            boolean completionMatches = completed.isEmpty()
                    || (reservation.target().acknowledged(completed.orElseThrow().versionId())
                        .equals(completed.orElseThrow()) && acknowledgedPartCount == plan.partCount());
            if (reservation.transferKind() != StageTransferKind.MULTIPART
                    || reservation.target().sizeBytes() != plan.sizeBytes()
                    || acknowledgedPartCount < 0 || acknowledgedPartCount > plan.partCount()
                    || (upload.isEmpty() && (acknowledgedPartCount != 0 || completed.isPresent()))
                    || upload.filter(value -> !value.target().equals(reservation.target())).isPresent()
                    || !completionMatches) {
                throw new IllegalArgumentException("Stage multipart resume state differs from its reservation");
            }
        }
    }

    /** Read-only prospective state; only the current authority's subsequent exact admission grants custody. */
    public record OpenProposal(State state) {
        public OpenProposal { Objects.requireNonNull(state); }
    }

    /** One immutable, byte-bounded ordered page of the already frozen original part manifest. */
    public record PartPage(int afterPart, int totalParts, List<UploadedPart> parts) {
        public PartPage {
            parts = List.copyOf(parts);
            if (totalParts < 1 || totalParts > MAX_PARTS || afterPart < 0 || afterPart > totalParts
                    || parts.size() > MAX_PAGE_ITEMS || parts.size() > totalParts - afterPart
                    || (parts.isEmpty() && afterPart != totalParts)) {
                throw new IllegalArgumentException("Invalid Stage multipart completion page");
            }
            int bytes = PAGE_OVERHEAD_BYTES;
            for (int i = 0; i < parts.size(); i++) {
                var part = parts.get(i);
                if (part.partNumber() != afterPart + i + 1) {
                    throw new IllegalArgumentException("Stage multipart completion page is not contiguous");
                }
                bytes += partBytes(part);
            }
            if (bytes > MAX_PAGE_BYTES) throw new IllegalArgumentException("Stage multipart page exceeds byte limit");
        }

        /** The authority chooses the largest prefix that fits both item and conservative wire byte limits. */
        public static PartPage bounded(int after, int total, List<UploadedPart> candidates) {
            var page = new ArrayList<UploadedPart>();
            int bytes = PAGE_OVERHEAD_BYTES;
            for (var candidate : candidates) {
                int cost = partBytes(candidate);
                if (page.size() == MAX_PAGE_ITEMS || bytes + cost > MAX_PAGE_BYTES) break;
                page.add(candidate);
                bytes += cost;
            }
            return new PartPage(after, total, page);
        }

        private static int partBytes(UploadedPart part) {
            String etag = part.etag();
            if (part.size() <= 0 || etag.isBlank() || etag.length() > MAX_ETAG_BYTES
                    || !StandardCharsets.UTF_8.newEncoder().canEncode(etag)
                    || etag.getBytes(StandardCharsets.UTF_8).length > MAX_ETAG_BYTES
                    || etag.codePoints().anyMatch(Character::isISOControl)) {
                throw new IllegalArgumentException("Stage multipart receipt is outside its durable wire bounds");
            }
            return PART_OVERHEAD_BYTES + MAX_JSON_ESCAPE_BYTES * etag.getBytes(StandardCharsets.UTF_8).length;
        }

        @Override public List<UploadedPart> parts() { return List.copyOf(parts); }
        public int nextAfter() { return afterPart + parts.size(); }
    }

    public static final class OriginalUpload {
        private final Reservation reservation;
        private final ReservedMultipartUpload upload;

        private OriginalUpload(Reservation reservation, ReservedMultipartUpload upload) {
            if (!reservation.target().equals(upload.target())) {
                throw new IllegalArgumentException("Original upload differs from reserved target");
            }
            this.reservation = reservation;
            this.upload = upload;
        }

        public Reservation reservation() { return reservation; }
        public ReservedMultipartUpload upload() { return upload; }
    }

    public static final class OriginalPart {
        private final Reservation reservation;
        private final ReservedMultipartUpload upload;
        private final Part part;
        private final UploadedPart receipt;

        private OriginalPart(Reservation reservation, ReservedMultipartUpload upload, Part part,
                UploadedPart receipt) {
            if (!reservation.target().equals(upload.target())
                    || part.number() != receipt.partNumber() || part.length() != receipt.size()) {
                throw new IllegalArgumentException("Original part ACK differs from planned window");
            }
            this.reservation = reservation;
            this.upload = upload;
            this.part = part;
            this.receipt = receipt;
        }

        public Reservation reservation() { return reservation; }
        public ReservedMultipartUpload upload() { return upload; }
        public Part part() { return part; }
        public UploadedPart receipt() { return receipt; }
    }

    /** Only created on the actual original COMPLETE response, not on durable readback recovery. */
    public static final class OriginalCompletion {
        private final OriginalAcknowledgement acknowledgement;
        private final ReservedMultipartUpload upload;

        private OriginalCompletion(OriginalAcknowledgement acknowledgement, ReservedMultipartUpload upload) {
            if (!acknowledgement.reservation().target().equals(upload.target())) {
                throw new IllegalArgumentException("Original completion differs from reserved upload");
            }
            this.acknowledgement = acknowledgement;
            this.upload = upload;
        }

        public OriginalAcknowledgement acknowledgement() { return acknowledgement; }
        public ReservedMultipartUpload upload() { return upload; }
    }

    /** Same Stage nonce fence: all issue operations are once-only durable transactions before I/O. */
    public interface Authority {
        /** Read-only proposal, before the Worker validates its actual new/continuing provider target. */
        OpenProposal proposeOpen(CopyReceipt content, UUID freshId);
        /** The authority rechecks the complete same proposal before admitting current write/readback custody. */
        State admitOpen(OpenProposal proposed);
        void acknowledgeUpload(OriginalUpload original);
        void issuePart(Reservation reservation, Part part);
        void acknowledgePart(OriginalPart original);
        void freezeCompletion(Reservation reservation);
        PartPage completionParts(Reservation reservation, int afterPart, int maxItems);
        void acknowledgeCompletion(OriginalCompletion original);

        /** Retain only a joined original receipt, with no active issue or selection authority. */
        default void retainLateUpload(OriginalUpload original) {}
        default void retainLatePart(OriginalPart original) {}
        default void retainLateCompletion(OriginalCompletion original) {}

        Selection select(VerifiedReadback verification);
    }

    /** Origin-bound active internal receiver. No late evidence, public selection or grant renewal operation. */
    public interface ActiveReceiver {
        OpenProposal proposeOpen(CopyReceipt content, UUID freshId);
        State admitOpen(OpenProposal proposed);
        void acknowledgeUploadActive(Reservation reservation, ReservedMultipartUpload upload);
        void issuePart(Reservation reservation, Part part);
        void acknowledgePartActive(Reservation reservation, ReservedMultipartUpload upload, Part part,
                UploadedPart receipt);
        void freezeCompletion(Reservation reservation);
        PartPage completionParts(Reservation reservation, int afterPart, int maxItems);
        void acknowledgeCompletionActive(Reservation reservation, ReservedMultipartUpload upload,
                ExactObjectRevision revision);
        Selection selectActive(Reservation reservation, ExactObjectRevision revision, String verifiedSha256);
    }

    /** Execute one fresh or positively resumed private Stage reservation under the existing task budget. */
    public static Selection publish(Authority authority, ObjectStoreAccessor accessor, ObjectLocation destination,
            CopyReceipt content, Path draft, Admission admission) throws IOException {
        Objects.requireNonNull(authority);
        Objects.requireNonNull(admission);
        var plan = Plan.of(content.object().size());
        if (!accessor.supportsExactVersionReads() || accessor.storageType() != destination.profile().type()
                || !Sha256Digests.equalSha256(destination.revisionScopeSha256(), content.backendSha256())) {
            throw new IllegalArgumentException("Stage reserved multipart backend is unqualified");
        }
        var attrs = Files.readAttributes(draft, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!attrs.isRegularFile() || attrs.size() != plan.sizeBytes()) {
            throw new IOException("Stage draft differs from planned content length");
        }
        admission.checkpoint();
        var proposal = authority.proposeOpen(content, UUID.randomUUID());
        var prospective = proposal.state();
        var reservation = prospective.reservation();
        if (!prospective.plan().equals(plan) || !reservation.content().equals(content)
                || !reservation.relativePath().equals(StageExactPublication.publicationPath(
                        reservation.publicationId(), content))
                || !destination.exactTarget(reservation.relativePath(), plan.sizeBytes())
                    .equals(reservation.target())) {
            throw new IllegalArgumentException("Stage proposed multipart state differs from configured route");
        }
        if (prospective.completed().isEmpty()) {
            if (!accessor.supportsReservedMultipart(destination)) {
                throw new IllegalArgumentException("Stage reserved multipart writer is unqualified");
            }
            if (!reservation.target().equals(accessor.requireReservedMultipartTarget(destination,
                    reservation.relativePath(), plan.sizeBytes()))) {
                throw new IllegalArgumentException("Stage multipart target differs from validated provider route");
            }
        }
        admission.checkpoint();
        var state = authority.admitOpen(proposal);
        if (!state.equals(prospective)) {
            throw new IllegalArgumentException("Stage admitted multipart state differs from validated proposal");
        }
        OriginalAcknowledgement original;
        if (state.completed().isPresent()) {
            original = StageExactPublication.original(reservation, state.completed().orElseThrow());
        } else {
            original = transfer(authority, accessor, destination, state, draft, admission);
        }
        var verified = StageExactPublication.verify(accessor, destination, original, admission, READ_WINDOW_BYTES);
        admission.checkpoint();
        return StageExactPublication.requireSelected(accessor, destination, verified,
                authority.select(verified), admission);
    }

    private static OriginalAcknowledgement transfer(Authority authority, ObjectStoreAccessor accessor,
            ObjectLocation destination, State state, Path draft, Admission admission) throws IOException {
        var reservation = state.reservation();
        var upload = state.upload().orElseGet(() -> {
            admission.checkpoint();
            var original = accessor.beginReservedMultipart(destination, reservation.relativePath(),
                    state.plan().sizeBytes(), "application/octet-stream");
            var receipt = new OriginalUpload(reservation, original);
            StageExactPublication.retainIfPersistenceFails(() -> authority.acknowledgeUpload(receipt),
                    () -> authority.retainLateUpload(receipt));
            return original;
        });
        var checksums = submitParts(authority, accessor, destination, state, draft, admission, upload);
        admission.checkpoint();
        authority.freezeCompletion(reservation);
        var parts = completionParts(authority, state, admission, checksums);
        var manifest = MultipartPartManifest.forReservedTarget(upload, parts);
        admission.checkpoint();
        var revision = accessor.completeReservedMultipart(destination, reservation.relativePath(), upload,
                manifest.parts());
        var original = StageExactPublication.original(reservation, revision);
        var receipt = new OriginalCompletion(original, upload);
        StageExactPublication.retainIfPersistenceFails(() -> authority.acknowledgeCompletion(receipt),
                () -> authority.retainLateCompletion(receipt));
        return original;
    }

    /** One bounded pass over the original draft, including already acknowledged windows on resume. */
    private static long[] submitParts(Authority authority, ObjectStoreAccessor accessor, ObjectLocation destination,
            State state, Path draft, Admission admission, ReservedMultipartUpload upload) throws IOException {
        var reservation = state.reservation();
        var checksums = new long[state.plan().partCount()];
        var digest = Sha256Digests.sha256();
        try (var channel = FileChannel.open(draft, StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
            var source = new DigestInputStream(new CheckedInput(Channels.newInputStream(channel), admission), digest);
            for (int number = 1; number <= checksums.length; number++) {
                var part = state.plan().part(number);
                var crc = new CRC32();
                var window = new ExactUploadStream(new CheckedInputStream(source, crc), part.length());
                admission.checkpoint();
                if (number <= state.acknowledgedPartCount()) {
                    window.transferTo(java.io.OutputStream.nullOutputStream());
                    window.requireConsumed();
                } else {
                    admission.reserveWrite(part.length());
                    admission.checkpoint();
                    authority.issuePart(reservation, part);
                    var original = accessor.uploadReservedPart(destination, reservation.relativePath(), upload,
                            number, window, part.length());
                    window.requireConsumed();
                    var receipt = new OriginalPart(reservation, upload, part, original);
                    StageExactPublication.retainIfPersistenceFails(() -> authority.acknowledgePart(receipt),
                            () -> authority.retainLatePart(receipt));
                }
                checksums[number - 1] = crc.getValue();
            }
            if (source.read() != -1 || !Sha256Digests.equalSha256(HexFormat.of().formatHex(digest.digest()),
                    reservation.content().object().checksum())) {
                throw new IOException("Stage multipart draft differs from original content");
            }
        }
        return checksums;
    }

    private static List<UploadedPart> completionParts(Authority authority, State state, Admission admission,
            long[] checksums) {
        var result = new ArrayList<UploadedPart>(state.plan().partCount());
        while (result.size() < state.plan().partCount()) {
            admission.checkpoint();
            var page = authority.completionParts(state.reservation(), result.size(), MAX_PAGE_ITEMS);
            if (page.afterPart() != result.size() || page.totalParts() != state.plan().partCount()) {
                throw new IllegalStateException("Stage multipart completion cursor differs from its exact plan");
            }
            for (var part : page.parts()) {
                if (part.size() != state.plan().part(part.partNumber()).length()) {
                    throw new IllegalStateException(
                            "Stage multipart completion receipt differs from planned byte window");
                }
                result.add(new UploadedPart(part.partNumber(), part.etag(), part.size(),
                        OptionalLong.of(checksums[part.partNumber() - 1])));
            }
        }
        return List.copyOf(result);
    }

    /** Check the existing task owner/deadline throughout the bounded borrowed input. */
    private static final class CheckedInput extends FilterInputStream {
        private final Admission admission;

        CheckedInput(InputStream input, Admission admission) {
            super(input);
            this.admission = admission;
        }

        @Override public int read() throws IOException {
            admission.checkpoint();
            int value = super.read();
            admission.checkpoint();
            return value;
        }

        @Override public int read(byte[] buffer, int offset, int length) throws IOException {
            admission.checkpoint();
            int count = super.read(buffer, offset, length);
            admission.checkpoint();
            return count;
        }
    }
}
