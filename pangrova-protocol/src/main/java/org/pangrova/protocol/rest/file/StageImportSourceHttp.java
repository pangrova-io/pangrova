package org.pangrova.protocol.rest.file;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.RelativeObjectPath;
import org.pangrova.common.enums.StagePublicationMode;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Credential-free private managed FILE source scope, deliberately distinct from relational COPY. */
public final class StageImportSourceHttp {
    private StageImportSourceHttp() {}

    public record Scope(String tenantId, String principal, UUID importId, String manifestSha256,
                        String sourceSha256, String executionId, String taskId, String workerId,
                        String workerAdmissionDomain, String workerIncarnation,
                        String ownerId, String ownerIncarnation, long ownerFencingToken,
                        long controlEpoch, long deadlineEpochMs, StagePublicationMode publicationMode,
                        boolean cleanupOnly) {
        public Scope(String tenantId, String principal, UUID importId, String manifestSha256,
                String sourceSha256, String executionId, String taskId, String workerId,
                String workerAdmissionDomain, String workerIncarnation, String ownerId, String ownerIncarnation,
                long ownerFencingToken, long controlEpoch, long deadlineEpochMs, StagePublicationMode publicationMode) {
            this(tenantId, principal, importId, manifestSha256, sourceSha256, executionId, taskId, workerId,
                    workerAdmissionDomain, workerIncarnation, ownerId, ownerIncarnation, ownerFencingToken,
                    controlEpoch, deadlineEpochMs, publicationMode, false);
        }
        public Scope {
            Objects.requireNonNull(importId);
            Objects.requireNonNull(publicationMode);
            if (cleanupOnly && publicationMode != StagePublicationMode.GOVERNED_CONTENT) {
                throw new IllegalArgumentException("Stage cleanup-only scope requires governed content mode");
            }
            for (String value : List.of(tenantId, principal, executionId, taskId, workerId,
                    workerAdmissionDomain, workerIncarnation, ownerId, ownerIncarnation)) {
                if (value.isBlank() || value.length() > 1024 || value.codePoints().anyMatch(Character::isISOControl)) {
                    throw new IllegalArgumentException("Invalid Stage import source scope");
                }
            }
            if (!Sha256Digests.isSha256Hex(manifestSha256) || !Sha256Digests.isSha256Hex(sourceSha256)
                    || ownerFencingToken <= 0 || controlEpoch <= 0 || deadlineEpochMs <= 0) {
                throw new IllegalArgumentException("Invalid Stage import source fence");
            }
        }

        /** Domain-separated identity of the exact admitted source command, including cleanup mode. */
        public String commandSha256() {
            return Sha256Digests.sha256Hex(String.join("\0", "pangrova-stage-import-v2", tenantId, principal,
                    importId.toString(), manifestSha256, sourceSha256, executionId, taskId, workerId,
                    workerAdmissionDomain, workerIncarnation, ownerId, ownerIncarnation,
                    Long.toString(ownerFencingToken), Long.toString(controlEpoch), Long.toString(deadlineEpochMs),
                    publicationMode.name(), Boolean.toString(cleanupOnly)));
        }
    }

    public record Request(String nonce, Scope scope, String admissionSha256) {
        public Request {
            Objects.requireNonNull(scope);
            if (nonce == null || !nonce.matches("[A-Za-z0-9_-]{43}")
                    || !Sha256Digests.isSha256Hex(admissionSha256)) {
                throw new IllegalArgumentException("Invalid private Stage import admission");
            }
        }
        @Override public String toString() { return "StageImportSourceRequest[redacted]"; }
    }

    /** Secret-free current profile projection with one explicit canonical addressing mode. */
    public record Profile(String name, StorageType type, String bucket, String prefix, String endpoint,
                          String region, StorageAddressingMode addressingMode, String incarnationId, long revision) {
        public Profile {
            Objects.requireNonNull(type);
            Objects.requireNonNull(addressingMode);
        }

        @Override public String toString() { return "StageSourceProfile[redacted]"; }
    }

    /** The resolved bucket-relative Stage root and literal sealed source path are independent identities. */
    public record Source(String baseKey, String relativePath, String immutableVersion, String etag, long sizeBytes,
                         String mimeType) {
        public Source {
            Objects.requireNonNull(baseKey);
            RelativeObjectPath.require(relativePath);
        }

        @Override public String toString() { return "StageSource[redacted]"; }
    }

    public record Receipt(String sourceSha256, String tenantScope, String contentSha256, long sizeBytes,
                          String backendSha256, String mimeType, String governedFileUri) {}

    public record Multipart(String tenantScope, String contentSha256, long sizeBytes, String backendSha256,
                            String uploadId) {}

    public record MultipartOpen(Request request, Multipart transfer) {
        @Override public String toString() { return "StageMultipartOpen[redacted]"; }
    }

    public record MultipartResult(Request request, Multipart transfer, String disposition, String authoredVersion) {
        @Override public String toString() { return "StageMultipartResult[redacted]"; }
    }

    public record Redemption(Profile profile, Source source, String backendSha256, Receipt prepared,
                             List<Multipart> pendingMultipart) {
        public Redemption { pendingMultipart = List.copyOf(pendingMultipart); }
        @Override public String toString() { return "StageImportRedemption[redacted]"; }
    }

    public record Record(Request request, Receipt receipt) {
        @Override public String toString() { return "StageImportSourceRecord[redacted]"; }
    }
}
