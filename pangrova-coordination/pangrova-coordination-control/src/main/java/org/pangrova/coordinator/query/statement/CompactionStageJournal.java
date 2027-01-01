package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority.CanonicalRequest;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority.Original;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority.OriginalDispatch;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority.StageEvidence;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.TaskStateEvent;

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
     * Persists the exact canonical original request before its first external
     * transport entry. Only the creator of the durable transport record receives
     * a binding. An identical prior claim returns empty and cannot authorize a
     * second send. Different bytes must be rejected.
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
