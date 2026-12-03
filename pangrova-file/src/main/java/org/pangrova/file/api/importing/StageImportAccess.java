package org.pangrova.file.api.importing;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;

import java.util.Objects;
import java.util.UUID;

/** Exact Worker preparation scope; a ticket is a short-lived private bearer, never durable content. */
@Experimental
public final class StageImportAccess {
    private StageImportAccess() {}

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

    public record Redemption(StageImportManifest manifest, StageImportManifest.Source source) {}
}
