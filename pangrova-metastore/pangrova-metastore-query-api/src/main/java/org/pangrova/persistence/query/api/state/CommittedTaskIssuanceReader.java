package org.pangrova.persistence.query.api.state;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.util.Optional;
import java.util.UUID;

/** Exact original committed pre-dispatch task issuance observation under a current execution owner. */
@Internal
public interface CommittedTaskIssuanceReader {
    /**
     * Finds only the original exact committed event for the supplied current execution owner, task,
     * Worker and canonical admission seal. Missing, malformed or stale evidence is absent;
     * unavailable or unconfirmed storage must propagate failure, never synthesize absence.
     * This is not new task admission, peer authentication, authorization, or historical predecessor
     * recovery. Callers independently establish and recheck the original execution and Worker authority.
     */
    Optional<TaskStateEvent> findCommittedTaskIssuance(ExecutionAnchor anchor, UUID eventId,
            String taskId, String workerId, byte[] admissionSeal);
}
