package org.pangrova.persistence.generation.api.execution;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.page.GenerationLease;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Original, non-secret multipart metadata for one existing generation attempt.
 * The journal never grants provider access or publishes an artifact.
 */
@Internal
public interface GenerationMultipartJournal {
    long PART_BYTES = 8L * 1024 * 1024;
    int MAX_PARTS = 10_000;
    // One page remains below the existing 64 KiB control envelope, including JSON escaping.
    int MAX_PAGE = 8;

    enum Phase {
        RESERVED, INITIATING, UPLOADING, PART_ISSUED, COMPLETING, COMPLETED, ABORTING, ABORTED
    }

    /** Content measured on the original prepared spool before entering the provider. */
    record Draft(int ordinal, String sha256, long sizeBytes) {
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
    record Part(int number, long sizeBytes, String etag) {
        public Part {
            if (number < 1 || number > MAX_PARTS || sizeBytes < 1 || sizeBytes > PART_BYTES) {
                throw new IllegalArgumentException("Invalid multipart part receipt");
            }
            requireReceipt(etag);
        }
    }

    /** Original provider completion response, never a later current-object observation. */
    record Completion(String versionId, String etag) {
        public Completion {
            requireReceipt(versionId);
            requireReceipt(etag);
            if (versionId.equals("null")) throw new IllegalArgumentException("Missing immutable version");
        }
    }

    /** Independent exact-version data read, after the original complete receipt has been retained. */
    record Verification(ExactObjectRevision revision, String observedSha256) {
        public Verification {
            Objects.requireNonNull(revision);
            if (!Sha256Digests.isSha256Hex(observedSha256)) {
                throw new IllegalArgumentException("Original multipart readback lacks its measured digest");
            }
            observedSha256 = observedSha256.toLowerCase(java.util.Locale.ROOT);
        }
    }

    record State(Draft draft, String targetUri, Phase phase, Optional<String> uploadId,
            int acknowledgedParts, Optional<Completion> completion, Optional<Verification> verification) {
        public State {
            Objects.requireNonNull(draft);
            Objects.requireNonNull(targetUri);
            Objects.requireNonNull(phase);
            Objects.requireNonNull(uploadId);
            Objects.requireNonNull(completion);
            Objects.requireNonNull(verification);
            uploadId.ifPresent(GenerationMultipartJournal::requireReceipt);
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

    State reserve(GenerationLease lease, Draft draft, Instant now);

    State load(GenerationLease lease, int ordinal, Instant now);

    State beginInitiation(GenerationLease lease, int ordinal, Instant now);

    State recordUpload(GenerationLease lease, int ordinal, String originalUploadId, Instant now);

    State beginPart(GenerationLease lease, int ordinal, int part, Instant now);

    State recordPart(GenerationLease lease, int ordinal, String uploadId, Part original, Instant now);

    List<Part> partsAfter(GenerationLease lease, int ordinal, int afterPart, Instant now);

    State beginCompletion(GenerationLease lease, int ordinal, Instant now);

    State recordCompletion(GenerationLease lease, int ordinal, String uploadId, Completion original, Instant now);

    State recordVerified(GenerationLease lease, int ordinal, Verification original, Instant now);

    State beginAbort(GenerationLease lease, int ordinal, Instant now);

    State recordAbort(GenerationLease lease, int ordinal, String uploadId, Instant now);

    private static void requireReceipt(String value) {
        if (value == null || value.isBlank() || value.length() > 1024
                || value.getBytes(StandardCharsets.UTF_8).length > 1024
                || value.chars().anyMatch(ch -> Character.isWhitespace(ch) || Character.isISOControl(ch))) {
            throw new IllegalArgumentException("Invalid original multipart acknowledgement");
        }
    }
}
