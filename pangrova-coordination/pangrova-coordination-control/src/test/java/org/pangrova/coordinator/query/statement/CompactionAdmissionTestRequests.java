package org.pangrova.coordinator.query.statement;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskRequest;

/** Uses the production scheduler's canonical request construction without declaring Native Worker qualification. */
public final class CompactionAdmissionTestRequests {
    private CompactionAdmissionTestRequests() {}

    public static TaskRequest create(CompactionStageCodec.Work work, ExecutionAnchor owner,
            SecurityContext security, long deadlineMs, long controlEpoch,
            org.pangrova.protocol.v2.WorkerExecutionIdentity worker, StageResourceGrant grant) {
        return WorkerCompactionAdmissionSelector.request(work, owner, security, deadlineMs, controlEpoch,
                WorkerExecutionIdentity.from(worker), grant).taskRequest();
    }
}
