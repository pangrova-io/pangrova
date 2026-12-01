package org.pangrova.coordinator.exception;

import java.util.List;
import java.util.function.Predicate;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.coordinator.worker.PreparedWorkerGrants;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;

/** Transient pre-issuance contention with the original positively observed local grants. */
@Internal
public final class CohortCapacityPendingException extends NoAvailableWorkerException {
    private final long potentialSlots;
    private final boolean completeAssignment;
    private static final long serialVersionUID = 1L;
    private final transient List<PreparedWorkerGrants.Attempt> blockers;
    private final transient Predicate<PreparedWorkerGrants.Attempt> retainedGrant;

    private CohortCapacityPendingException(long potentialSlots, boolean completeAssignment,
            List<PreparedWorkerGrants> observations, Predicate<PreparedWorkerGrants.Attempt> retainedGrant) {
        super("Complete cohort is waiting for pending local Worker grant issuance");
        this.potentialSlots = potentialSlots;
        this.completeAssignment = completeAssignment;
        // Aggregate-only legacy sizing observations cannot authorize asynchronous deferral.
        blockers = observations.stream().anyMatch(observation -> observation.attempts().isEmpty())
                ? List.of() : observations.stream().flatMap(observation -> observation.attempts().stream())
                        .distinct().toList();
        this.retainedGrant = retainedGrant;
    }

    public static CohortCapacityPendingException selection(long potentialSlots, List<PreparedWorkerGrants> observations,
            Predicate<PreparedWorkerGrants.Attempt> retainedGrant) {
        return new CohortCapacityPendingException(potentialSlots, false, observations, retainedGrant);
    }

    public static CohortCapacityPendingException revalidation(PreparedWorkerGrants observation,
            Predicate<PreparedWorkerGrants.Attempt> retainedGrant) {
        // Grant revalidation happens only after the complete cohort was assigned.
        return new CohortCapacityPendingException(0, true, List.of(observation), retainedGrant);
    }

    /** A raw partial slot, unwitnessed grant, or same-query dependency is not a safe wait. */
    public boolean canDeferWholeCohort(int taskCount, String executionId) {
        return taskCount > 0 && blockers != null && !blockers.isEmpty() && retainedGrant != null
                && (completeAssignment || potentialSlots >= taskCount)
                && blockers.stream().allMatch(blocker -> blocker.exact()
                        && !executionId.equals(blocker.executionId()));
    }

    /** Exact prior local attempts stay retained across PREPARED -> ENTERED until physical drain. */
    public boolean awaitingDrain() {
        return blockers == null || retainedGrant == null || blockers.stream().anyMatch(retainedGrant);
    }
}
