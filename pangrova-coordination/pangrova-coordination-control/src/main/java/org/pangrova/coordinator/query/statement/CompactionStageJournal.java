package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority.CanonicalRequest;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority.Original;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority.StageEvidence;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

/** One table epoch and exact group per issued original, stage output and independent drain. */
@Internal
public interface CompactionStageJournal {
    boolean enroll(CompactionIssuance issuance);

    Optional<Original> original(CompactionStageCodec.Work work);

    Optional<CanonicalRequest> originalRequest(CompactionStageCodec.Work work);

    Optional<StageEvidence> stageEvidence(CompactionStageCodec.Work work);

    void stage(TaskRequest request, TaskStateEvent event);

    void drain(TaskRequest request, byte[] receipt);

    boolean recover(CompactionStageCodec.Work work, ExecutionAnchor successor, long revision, byte[] receipt);

    /**
     * Exact original external dispatch persisted by its durable owner before any
     * Worker transport entry. The binding retains the original operation ID,
     * attempt ID, Worker endpoint and owner fence.
     */
    record OriginalDispatch(String operationId, String attemptId, String workerId, String workerHost, int workerHttpPort,
                            long fencingToken, byte[] canonicalRequest, boolean resolved) {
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

    /**
     * Persists the exact canonical original request before its first external
     * transport entry. Repeated persistence of the same bytes is idempotent;
     * different bytes are rejected.
     */
    Optional<OriginalDispatch> retainOriginalDispatch(CompactionStageCodec.Work work, byte[] canonicalRequest);

    /**
     * Resolves an original dispatch that this process did not acknowledge. A
     * present binding must never be sent again; absent means no durable owner
     * record exists for this work. The durable owner queries its existing
     * original-operation resolution contract, never a generic lookup.
     */
    Optional<OriginalDispatch> resolveOriginalDispatch(CompactionStageCodec.Work work);
}
