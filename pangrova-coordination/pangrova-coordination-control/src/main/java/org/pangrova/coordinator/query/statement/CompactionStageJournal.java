package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority.CanonicalRequest;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority.Original;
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
}
