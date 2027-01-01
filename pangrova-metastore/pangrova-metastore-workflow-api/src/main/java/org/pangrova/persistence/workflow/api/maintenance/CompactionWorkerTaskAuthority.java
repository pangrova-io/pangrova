package org.pangrova.persistence.workflow.api.maintenance;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Cross-domain point lookups and association with the sole durable task journal. */
@Experimental
public interface CompactionWorkerTaskAuthority {
    int MAX_STAGE_REQUEST_BYTES =
            org.pangrova.common.maintenance.constants.CompactionControlLimits.MAX_CANONICAL_STAGE_BYTES;

    /** One stable journal event and task identity per maintenance group attempt. */
    static String taskId(UUID groupAttemptId) {
        return "compact-" + Objects.requireNonNull(groupAttemptId);
    }

    /**
     * Atomically enrolls the exact physical issuance journal event and bounded canonical stage request.
     * A failure cannot leave a committed journal-only original. Only first enrollment authorizes
     * dispatch; a replay must recover the original ownership.
     */
    boolean enroll(TaskStateEvent event, byte[] canonicalRequest);

    /** Reads only this group's original issuance, without materializing other run tasks. */
    Optional<Original> original(UUID runId, long pageOrdinal, long groupOrdinal, UUID groupAttemptId);

    /** Reopens only the exact admitted request when a same-owner transport replay is needed. */
    Optional<CanonicalRequest> originalRequest(UUID runId, long pageOrdinal, long groupOrdinal, UUID groupAttemptId);

    /** Reads the original frozen stage report and request from their respective durable journal association. */
    Optional<StageEvidence> stageEvidence(UUID runId, long pageOrdinal, long groupOrdinal, UUID groupAttemptId);

    /** Exact bytes are retained for replay, not synthesized from the current maintenance owner. */
    record StageEvidence(byte[] canonicalRequest, TaskStateEvent.CompactionOutput output) {
        public StageEvidence {
            Objects.requireNonNull(canonicalRequest);
            Objects.requireNonNull(output);
            if (canonicalRequest.length == 0 || canonicalRequest.length > MAX_STAGE_REQUEST_BYTES) {
                throw new IllegalArgumentException("Original stage request exceeds its bounded envelope");
            }
            canonicalRequest = canonicalRequest.clone();
        }
        @Override public byte[] canonicalRequest() { return canonicalRequest.clone(); }

        @Override
        public boolean equals(Object other) {
            return other instanceof StageEvidence evidence && output.equals(evidence.output)
                    && Arrays.equals(canonicalRequest, evidence.canonicalRequest);
        }

        @Override
        public int hashCode() {
            return Objects.hash(output, Arrays.hashCode(canonicalRequest));
        }
    }

    /** Immutable canonical request retained by atomic issuance before its first transport entry. */
    record CanonicalRequest(byte[] bytes) {
        public CanonicalRequest {
            Objects.requireNonNull(bytes, "request");
            if (bytes.length == 0 || bytes.length > MAX_STAGE_REQUEST_BYTES) {
                throw new IllegalArgumentException("Original compaction request exceeds its bounded envelope");
            }
            bytes = bytes.clone();
        }
        @Override public byte[] bytes() { return bytes.clone(); }
        @Override public boolean equals(Object value) {
            return value instanceof CanonicalRequest other && Arrays.equals(bytes, other.bytes);
        }
        @Override public int hashCode() { return Arrays.hashCode(bytes); }
    }

    /** An original journal event cannot retire before its independent physical drain and settlement. */
    record Original(long rowId, Optional<TaskStateEvent> issuance, boolean bound, boolean drained) {
        public Original {
            Objects.requireNonNull(issuance, "issuance");
            if (drained && !bound || !drained && issuance.isEmpty()
                    || issuance.isPresent() != (rowId > 0)) {
                throw new IllegalArgumentException("Original compaction task is missing required journal evidence");
            }
        }
    }

    /** Exact original external dispatch retained before any Worker transport entry. */
    record OriginalDispatch(String operationId, String attemptId, String workerId, String workerHost,
                            int workerHttpPort, long fencingToken, byte[] canonicalRequest, boolean resolved) {
        public OriginalDispatch {
            if (operationId == null || operationId.isBlank() || attemptId == null || attemptId.isBlank()
                    || workerId == null || workerId.isBlank() || workerHost == null || workerHost.isBlank()
                    || workerHttpPort <= 0 || workerHttpPort > 65_535 || fencingToken <= 0) {
                throw new IllegalArgumentException("Incomplete original dispatch binding");
            }
            Objects.requireNonNull(canonicalRequest, "canonicalRequest");
            if (canonicalRequest.length == 0) {
                throw new IllegalArgumentException("Missing original dispatch request");
            }
            canonicalRequest = canonicalRequest.clone();
        }

        @Override public byte[] canonicalRequest() { return canonicalRequest.clone(); }

        @Override public boolean equals(Object other) {
            return other instanceof OriginalDispatch value && operationId.equals(value.operationId)
                    && attemptId.equals(value.attemptId) && workerId.equals(value.workerId)
                    && workerHost.equals(value.workerHost) && workerHttpPort == value.workerHttpPort
                    && fencingToken == value.fencingToken && resolved == value.resolved
                    && Arrays.equals(canonicalRequest, value.canonicalRequest);
        }

        @Override public int hashCode() {
            return Objects.hash(operationId, attemptId, workerId, workerHost, workerHttpPort, fencingToken,
                    resolved, Arrays.hashCode(canonicalRequest));
        }
    }
}
