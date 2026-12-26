package org.pangrova.file.api.importing;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.UUID;

/** Exact Worker preparation scope; a ticket is a short-lived private bearer, never durable content. */
@Experimental
public final class StageImportAccess {
    private StageImportAccess() {}

    /** Stable read lifecycle IDs shared by the issuing owner and durable recovery code. */
    public static final class FrozenReadIdentity {
        private FrozenReadIdentity() {}

        public static UUID issue(UUID importId, String manifest, String rows) {
            return named("pangrova.frozen-file-read.issue.v1:" + importId + ":" + manifest + ":" + rows);
        }

        public static String task(UUID issued) { return "stage-frozen-read-" + issued; }
        public static UUID claim(UUID issued) { return named("pangrova.stage-frozen-file-read.claim.v1:" + issued); }
        public static UUID result(UUID issued) { return named("pangrova.stage-frozen-file-read.result.v1:" + issued); }

        public static UUID stoppedBeforeStorage(UUID issued) {
            return named("pangrova.stage-frozen-file-read.stopped-before-storage.v1:" + issued);
        }

        public static UUID stoppedAfterStorageJoined(UUID issued) {
            return named("pangrova.stage-frozen-file-read.stopped-after-storage-joined.v1:" + issued);
        }

        private static UUID named(String value) {
            return UUID.nameUUIDFromBytes(value.getBytes(StandardCharsets.US_ASCII));
        }
    }

    public record Attempt(String executionId, String taskId, String workerId, String workerAdmissionDomain,
                          String workerIncarnation, String ownerId, String ownerIncarnation, long fencingToken,
                          long controlEpoch, long deadlineEpochMs, String admissionSha256,
                          StagePublicationMode publicationMode, boolean cleanupOnly) {
        public Attempt(String executionId, String taskId, String workerId, String workerAdmissionDomain,
                String workerIncarnation, String ownerId, String ownerIncarnation, long fencingToken,
                long controlEpoch, long deadlineEpochMs, String admissionSha256, StagePublicationMode publicationMode) {
            this(executionId, taskId, workerId, workerAdmissionDomain, workerIncarnation, ownerId,
                    ownerIncarnation, fencingToken, controlEpoch, deadlineEpochMs, admissionSha256,
                    publicationMode, false);
        }
        public Attempt {
            Objects.requireNonNull(publicationMode);
            if (cleanupOnly && publicationMode != StagePublicationMode.GOVERNED_CONTENT) {
                throw new IllegalArgumentException("Stage cleanup-only admission requires governed content mode");
            }
            for (String value : new String[]{executionId, taskId, workerId, workerAdmissionDomain,
                    workerIncarnation, ownerId, ownerIncarnation}) {
                if (value == null || value.isBlank() || value.length() > 1024) {
                    throw new IllegalArgumentException("Incomplete Stage import attempt identity");
                }
            }
            if (fencingToken <= 0 || controlEpoch <= 0 || deadlineEpochMs <= 0
                    || !Sha256Digests.isSha256Hex(admissionSha256)) {
                throw new IllegalArgumentException("Invalid Stage import execution fence");
            }
        }
    }

    public record Ticket(String bearer) {
        public Ticket {
            if (bearer == null || !bearer.matches("[A-Za-z0-9_-]{43}")) {
                throw new IllegalArgumentException("Invalid Stage import ticket");
            }
        }
        @Override public String toString() { return "StageImportTicket[redacted]"; }
    }

    public record Request(UUID importId, String manifestSha256, String sourceSha256, Attempt attempt, Ticket ticket) {
        public Request {
            Objects.requireNonNull(importId);
            Objects.requireNonNull(attempt);
            Objects.requireNonNull(ticket);
            if (!Sha256Digests.isSha256Hex(manifestSha256) || !Sha256Digests.isSha256Hex(sourceSha256)) {
                throw new IllegalArgumentException("Invalid Stage import request identity");
            }
        }
    }

    /** Typed joined exact result; the durable current reservation and canonical retained winner must still agree. */
    @org.pangrova.common.api.annotation.Internal
    public record JoinedExactPublication(StageImportManifest.CopyReceipt content,
                                         StageExactPublication.Selection selected) {
        public JoinedExactPublication {
            Objects.requireNonNull(content);
            Objects.requireNonNull(selected);
            if (!content.object().equals(selected.object())
                    || !Sha256Digests.equalSha256(content.backendSha256(), selected.backendSha256())) {
                throw new IllegalArgumentException("Joined Stage exact selection differs from its content");
            }
        }
    }

    /** Journal observation for a separate frozen read, not a preparation ticket or a Worker grant. */
    @org.pangrova.common.api.annotation.Internal
    public record FrozenReadIssue(String workerId, String taskId, long maxReadBytes, OriginalIssuance original) {
        public FrozenReadIssue {
            Objects.requireNonNull(original);
            if (workerId == null || workerId.isBlank() || workerId.length() > 1024
                    || taskId == null || taskId.isBlank() || taskId.length() > 1024 || maxReadBytes < 0) {
                throw new IllegalArgumentException("Invalid original frozen FILE read issuance");
            }
        }

        @Override public String toString() { return "Stage FILE read issuance[identity=REDACTED]"; }
    }

    /** Original canonical pre-dispatch issuance carried only by the trusted private producer authority. */
    @org.pangrova.common.api.annotation.Internal
    public record OriginalIssuance(UUID eventId, String admissionSha256, byte[] admissionSeal) {
        private static final int MAX_SEAL_BYTES = 65_536;

        public OriginalIssuance {
            Objects.requireNonNull(eventId);
            if (!Sha256Digests.isSha256Hex(admissionSha256) || admissionSeal == null
                    || admissionSeal.length == 0 || admissionSeal.length > MAX_SEAL_BYTES) {
                throw new IllegalArgumentException("Invalid original Stage issuance evidence");
            }
            admissionSeal = admissionSeal.clone();
        }

        @Override public byte[] admissionSeal() { return admissionSeal.clone(); }

        @Override public boolean equals(Object other) {
            return other instanceof OriginalIssuance value && eventId.equals(value.eventId)
                    && Sha256Digests.equalSha256(admissionSha256, value.admissionSha256)
                    && java.util.Arrays.equals(admissionSeal, value.admissionSeal);
        }

        @Override public int hashCode() {
            return Objects.hash(eventId, admissionSha256, java.util.Arrays.hashCode(admissionSeal));
        }
    }

    /** Exact original historical preparation issuance for recovery; neither new admission nor proof of drain. */
    @org.pangrova.common.api.annotation.Internal
    public record PredecessorIssuance(Attempt attempt, OriginalIssuance original, long timestampMs,
            String workerHost, int workerHttpPort) {
        private static final int MAX_TCP_PORT = 65_535;

        public PredecessorIssuance {
            Objects.requireNonNull(attempt);
            Objects.requireNonNull(original);
            if (!Sha256Digests.equalSha256(attempt.admissionSha256(), original.admissionSha256())
                    || workerHost == null || workerHost.isBlank() || workerHttpPort <= 0
                    || workerHttpPort > MAX_TCP_PORT || timestampMs < 0) {
                throw new IllegalArgumentException("Invalid original Stage predecessor issuance");
            }
        }
    }

    public record Redemption(StageImportManifest manifest, StageImportManifest.Source source) {}
}
