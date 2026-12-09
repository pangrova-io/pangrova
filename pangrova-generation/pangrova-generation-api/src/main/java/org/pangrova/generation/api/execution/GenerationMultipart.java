package org.pangrova.generation.api.execution;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Optional;

/** Shared neutral original multipart execution values, not an access or publication grant. */
@Internal
public final class GenerationMultipart {
    private GenerationMultipart() {}

    public static final long PART_BYTES = 8L * 1024 * 1024;
    public static final int MAX_PARTS = 10_000;
    // One page remains below the existing 64 KiB control envelope, including JSON escaping.
    public static final int MAX_PAGE = 8;

    public enum Phase {
        RESERVED, INITIATING, UPLOADING, PART_ISSUED, COMPLETING, COMPLETED, ABORTING, ABORTED
    }

    /** Content measured on the original prepared spool before entering the provider. */
    public record Draft(int ordinal, String sha256, long sizeBytes) {
        public Draft {
            if (ordinal < 0 || ordinal >= 1024 || !Sha256Digests.isSha256Hex(sha256)
                    || !sha256.equals(sha256.toLowerCase(java.util.Locale.ROOT))
                    || sizeBytes <= PART_BYTES || sizeBytes > PART_BYTES * MAX_PARTS) {
                throw new IllegalArgumentException("Invalid bounded multipart artifact draft");
            }
        }

        public int partCount() { return Math.toIntExact(1 + (sizeBytes - 1) / PART_BYTES); }

        public long partSize(int part) {
            if (part < 1 || part > partCount()) throw new IllegalArgumentException("Invalid multipart part");
            return Math.min(PART_BYTES, sizeBytes - (part - 1L) * PART_BYTES);
        }
    }

    /** Original provider acknowledgement of one exact, planned byte window. */
    public record Part(int number, long sizeBytes, String etag) {
        public Part {
            if (number < 1 || number > MAX_PARTS || sizeBytes < 1 || sizeBytes > PART_BYTES) {
                throw new IllegalArgumentException("Invalid multipart part receipt");
            }
            requireReceipt(etag);
        }
    }

    /** Original provider completion response, never a later current-object observation. */
    public record Completion(String versionId, String etag) {
        public Completion {
            requireReceipt(versionId);
            requireReceipt(etag);
            if (versionId.equals("null")) throw new IllegalArgumentException("Missing immutable version");
        }
    }

    /** Independent exact-version data read, after the original complete receipt has been retained. */
    public record Verification(ExactObjectRevision revision, String observedSha256) {
        public Verification {
            Objects.requireNonNull(revision);
            if (!Sha256Digests.isSha256Hex(observedSha256)) {
                throw new IllegalArgumentException("Original multipart readback lacks its measured digest");
            }
            observedSha256 = observedSha256.toLowerCase(java.util.Locale.ROOT);
        }
    }

    public record State(Draft draft, String targetUri, Phase phase, Optional<String> uploadId,
            int acknowledgedParts, Optional<Completion> completion, Optional<Verification> verification) {
        public State {
            Objects.requireNonNull(draft);
            Objects.requireNonNull(targetUri);
            Objects.requireNonNull(phase);
            Objects.requireNonNull(uploadId);
            Objects.requireNonNull(completion);
            Objects.requireNonNull(verification);
            uploadId.ifPresent(GenerationMultipart::requireReceipt);
            boolean beforeUpload = phase == Phase.RESERVED || phase == Phase.INITIATING;
            if (targetUri.isBlank() || beforeUpload != uploadId.isEmpty()
                    || (beforeUpload && acknowledgedParts != 0)
                    || acknowledgedParts < 0 || acknowledgedParts > draft.partCount()
                    || completion.isPresent() != (phase == Phase.COMPLETED)
                    || (phase == Phase.COMPLETED && acknowledgedParts != draft.partCount())) {
                throw new IllegalArgumentException("Invalid multipart journal cursor");
            }
            verification.ifPresent(value -> requireVerification(draft, completion, value));
        }

        private static void requireVerification(Draft draft, Optional<Completion> completion, Verification value) {
            if (completion.isEmpty() || !value.revision().versionId().equals(completion.orElseThrow().versionId())
                    || value.revision().sizeBytes() != draft.sizeBytes()
                    || !Sha256Digests.equalSha256(draft.sha256(), value.observedSha256())) {
                throw new IllegalArgumentException("Invalid original multipart readback");
            }
        }
    }

    /** Actual Native measurement; the current control owner derives the frozen typed storage scope. */
    public record MeasuredReadback(StorageType provider, String targetUri, String versionId,
            long sizeBytes, String observedSha256) {
        public MeasuredReadback {
            Objects.requireNonNull(provider);
            Objects.requireNonNull(targetUri);
            requireReceipt(versionId);
            if (targetUri.isBlank() || sizeBytes <= 0 || !Sha256Digests.isSha256Hex(observedSha256)) {
                throw new IllegalArgumentException("Original multipart readback identity is incomplete");
            }
        }
    }

    private static void requireReceipt(String value) {
        if (value == null || value.isBlank() || value.length() > 1024
                || value.getBytes(StandardCharsets.UTF_8).length > 1024
                || value.chars().anyMatch(ch -> Character.isWhitespace(ch) || Character.isISOControl(ch))) {
            throw new IllegalArgumentException("Invalid original multipart acknowledgement");
        }
    }
}
