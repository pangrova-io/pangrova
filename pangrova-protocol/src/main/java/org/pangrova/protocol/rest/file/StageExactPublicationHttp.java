package org.pangrova.protocol.rest.file;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Bounded private active exact publication commands. Contains neither payload bytes nor a governed FILE URI. */
public final class StageExactPublicationHttp {
    private static final int MAX_MIME_BYTES = 4096;

    private StageExactPublicationHttp() {}

    public record Content(String sourceSha256, String tenantScope, String contentSha256, long sizeBytes,
                          String backendSha256, String mimeType) {
        public Content {
            if (!Sha256Digests.isSha256Hex(sourceSha256) || !Sha256Digests.isSha256Hex(tenantScope)
                    || !Sha256Digests.isSha256Hex(contentSha256) || !Sha256Digests.isSha256Hex(backendSha256)
                    || sizeBytes < 0 || mimeType == null || mimeType.isBlank()
                    || mimeType.length() > MAX_MIME_BYTES || !StandardCharsets.UTF_8.newEncoder().canEncode(mimeType)
                    || mimeType.getBytes(StandardCharsets.UTF_8).length > MAX_MIME_BYTES
                    || mimeType.codePoints().anyMatch(Character::isISOControl)) {
                throw new IllegalArgumentException("Stage exact content identity is incomplete");
            }
        }

        @Override public String toString() { return "StageExactContent[redacted]"; }
    }

    public record Candidate(UUID publicationId, Content content, ExactObjectRevision.Target target) {
        public Candidate {
            Objects.requireNonNull(publicationId);
            Objects.requireNonNull(content);
            Objects.requireNonNull(target);
            if (target.sizeBytes() != content.sizeBytes()
                    || !Sha256Digests.equalSha256(target.scopeSha256(), content.backendSha256())) {
                throw new IllegalArgumentException("Stage exact target differs from content");
            }
        }

        @Override public String toString() { return "StageExactCandidate[redacted]"; }
    }

    public record Reserve(StageImportSourceHttp.Request task, Candidate candidate) {
        public Reserve {
            Objects.requireNonNull(task);
            Objects.requireNonNull(candidate);
        }

        @Override public String toString() { return "StageExactSingleReserve[redacted]"; }
    }

    /** A historical version is read-only. A new reservation must echo the exact requested candidate. */
    public record SingleState(Candidate candidate, ExactObjectRevision completed) {
        public SingleState {
            Objects.requireNonNull(candidate);
            if (completed != null && !candidate.target().acknowledged(completed.versionId()).equals(completed)) {
                throw new IllegalArgumentException("Stage single response differs from its ACK");
            }
        }

        @Override public String toString() { return "StageExactSingleState[redacted]"; }
    }

    public record Acknowledgement(Candidate candidate, ExactObjectRevision revision) {
        public Acknowledgement {
            Objects.requireNonNull(candidate);
            Objects.requireNonNull(revision);
            if (!candidate.target().acknowledged(revision.versionId()).equals(revision)) {
                throw new IllegalArgumentException("Stage exact acknowledgement differs from reserved target");
            }
        }

        @Override public String toString() { return "StageExactAcknowledgement[redacted]"; }
    }

    public record Acknowledge(StageImportSourceHttp.Request task, Acknowledgement acknowledgement) {
        public Acknowledge {
            Objects.requireNonNull(task);
            Objects.requireNonNull(acknowledgement);
        }

        @Override public String toString() { return "StageExactSingleAcknowledge[redacted]"; }
    }

    public record Select(StageImportSourceHttp.Request task, Acknowledgement acknowledgement, String verifiedSha256) {
        public Select {
            Objects.requireNonNull(task);
            Objects.requireNonNull(acknowledgement);
            if (!Sha256Digests.isSha256Hex(verifiedSha256)) {
                throw new IllegalArgumentException("Stage exact verification requires SHA-256");
            }
        }

        @Override public String toString() { return "StageExactSingleSelect[redacted]"; }
    }

    public record Selected(UUID publicationId, String tenantScope, String contentSha256, long sizeBytes,
                           String backendSha256, ExactObjectRevision revision) {
        public Selected {
            Objects.requireNonNull(publicationId);
            Objects.requireNonNull(revision);
            if (!Sha256Digests.isSha256Hex(tenantScope) || !Sha256Digests.isSha256Hex(contentSha256)
                    || revision.sizeBytes() != sizeBytes
                    || !Sha256Digests.equalSha256(revision.scopeSha256(), backendSha256)) {
                throw new IllegalArgumentException("Selected Stage exact identity differs from receipt");
            }
        }

        @Override public String toString() { return "StageExactSelected[redacted]"; }
    }

    /** A current exact attempt may have no positively verified selection yet. */
    public record SelectionState(Selected selected) {
        @Override public String toString() { return "StageExactSelectionState[redacted]"; }
    }

    /** Read-only proposed multipart state, without any historical custodian nonce. */
    public record MultipartState(Candidate candidate, long partBytes, int partCount, String uploadId,
                                 int acknowledgedPartCount, ExactObjectRevision completed) {
        public MultipartState { Objects.requireNonNull(candidate); }
        @Override public String toString() { return "StageExactMultipartState[redacted]"; }
    }

    public record ProposeMultipart(StageImportSourceHttp.Request task, Content content, UUID freshId) {
        @Override public String toString() { return "StageExactProposeMultipart[redacted]"; }
    }

    public record AdmitMultipart(StageImportSourceHttp.Request task, MultipartState proposal) {
        @Override public String toString() { return "StageExactAdmitMultipart[redacted]"; }
    }

    public record Upload(Candidate candidate, String uploadId) {
        @Override public String toString() { return "StageExactUpload[redacted]"; }
    }

    public record AcknowledgeUpload(StageImportSourceHttp.Request task, Upload upload) {
        @Override public String toString() { return "StageExactAcknowledgeUpload[redacted]"; }
    }

    public record PartWindow(int number, long offset, long length) {}

    public record IssuePart(StageImportSourceHttp.Request task, Candidate candidate, PartWindow part) {
        @Override public String toString() { return "StageExactIssuePart[redacted]"; }
    }

    public record PartReceipt(int number, String etag, long size) {
        @Override public String toString() { return "StageExactPartReceipt[number=" + number + ",redacted]"; }
    }

    public record PartEvidence(Upload upload, PartWindow part, PartReceipt receipt) {
        @Override public String toString() { return "StageExactPartEvidence[redacted]"; }
    }

    public record AcknowledgePart(StageImportSourceHttp.Request task, PartEvidence original) {
        @Override public String toString() { return "StageExactAcknowledgePart[redacted]"; }
    }

    public record FreezeCompletion(StageImportSourceHttp.Request task, Candidate candidate) {
        @Override public String toString() { return "StageExactFreezeCompletion[redacted]"; }
    }

    public record CompletionParts(StageImportSourceHttp.Request task, Candidate candidate, int afterPart,
                                  int maxItems) {
        @Override public String toString() { return "StageExactCompletionParts[redacted]"; }
    }

    public record PartPage(int afterPart, int totalParts, List<PartReceipt> parts) {
        public PartPage { parts = List.copyOf(parts); }
        @Override public List<PartReceipt> parts() { return List.copyOf(parts); }
        @Override public String toString() { return "StageExactPartPage[redacted]"; }
    }

    public record Completion(Acknowledgement acknowledgement, String uploadId) {
        @Override public String toString() { return "StageExactCompletion[redacted]"; }
    }

    public record AcknowledgeCompletion(StageImportSourceHttp.Request task, Completion original) {
        @Override public String toString() { return "StageExactAcknowledgeCompletion[redacted]"; }
    }
}
