package org.pangrova.coordinator.generation;

import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.util.Objects;
import java.util.Optional;

/** Artifact routing through the same durable HA ownership registry used by queries. */
public final class GenerationExecutionOwnership {
    private final HighAvailabilityCoordinationService coordination;
    private final String coordinatorId;
    private final org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority processAuthority;

    /** Binds the actual started Coordinator process, not a generated maintenance principal. */
    public GenerationExecutionOwnership(HighAvailabilityCoordinationService coordination, String coordinatorId) {
        this.coordination = Objects.requireNonNull(coordination, "coordination");
        if (coordinatorId == null || coordinatorId.isBlank()) {
            throw new IllegalArgumentException("coordinatorId must not be blank");
        }
        this.coordinatorId = coordinatorId;
        this.processAuthority = null;
    }

    /** Maintenance-only publication shares the bootstrap's real backend and process lifecycle. */
    public GenerationExecutionOwnership(org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority authority) {
        processAuthority = Objects.requireNonNull(authority, "authority");
        coordinatorId = authority.coordinatorId();
        coordination = null;
    }

    /** Acquires or recovers the job's backend-issued anchor; another live owner is never overridden. */
    public Optional<ExecutionAnchor> acquire(GenerationJobKey job) {
        if (processAuthority != null) {
            return processAuthority.acquire(job.executionId());
        }
        if (!coordination.acquireQueryOwnership(job.executionId(), coordinatorId)) {
            return Optional.empty();
        }
        return Optional.of(coordination.requireExecutionAnchor(job.executionId()));
    }

    /** Yields completed computation to a publisher or a replacement process without inventing a token. */
    public void yield(ExecutionAnchor anchor) {
        if (processAuthority != null) {
            processAuthority.yield(anchor);
            return;
        }
        coordination.yieldExecution(anchor);
    }

    /** Releases only the exact captured backend grant, never a re-acquired job key. */
    public void release(ExecutionAnchor expected) {
        Objects.requireNonNull(expected, "expected");
        if (!coordinatorId.equals(expected.ownerId())) {
            throw new IllegalArgumentException("artifact release belongs to another owner");
        }
        if (processAuthority != null) {
            processAuthority.release(expected);
            return;
        }
        // The original service also exposes exact-token release; no job-key
        // lookup or current owner string can replace the captured grant.
        coordination.releaseRecoveryClaim(expected);
    }

    /** Returns the actual owning Coordinator identifier. */
    public String coordinatorId() {
        return coordinatorId;
    }
}
