package org.pangrova.metastore.client;

import org.pangrova.protocol.meta.v1.CoordinatorMembershipMutationRequest;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipOutcome;
import org.pangrova.protocol.meta.v1.CurrentAnchorUnavailable;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionOwnerRejected;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailable;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailableReason;
import org.pangrova.protocol.meta.v1.TaskWindowUnavailable;
import org.pangrova.protocol.meta.v1.WorkerMutationRejected;
import org.pangrova.protocol.meta.v1.WorkerUnavailable;

/** Exhaustive generated-enum validation for in-band unavailable and rejection reasons. */
final class MetaReasonChecks {
    private MetaReasonChecks() {}

    static WorkerUnavailable.Reason workerUnavailable(WorkerUnavailable value, String message) {
        return switch (value.getReason()) {
            case NO_QUORUM, UNAVAILABLE, STALE_ROUTE, PERMISSION_DENIED, DEADLINE_EXCEEDED, CAPACITY ->
                value.getReason();
            case REASON_UNSPECIFIED, UNRECOGNIZED -> throw new IllegalArgumentException(message);
        };
    }

    static CurrentAnchorUnavailable.Reason currentAnchorUnavailable(CurrentAnchorUnavailable value, String message) {
        return switch (value.getReason()) {
            case NO_QUORUM, UNAVAILABLE, STALE_ROUTE, PERMISSION_DENIED, DEADLINE_EXCEEDED -> value.getReason();
            case REASON_UNSPECIFIED, UNRECOGNIZED -> throw new IllegalArgumentException(message);
        };
    }

    static ExecutionOwnerRejected.Reason executionOwnerRejection(ExecutionOwnerRejected value,
            ExecutionOwnerMutationRequest original, String message) {
        return switch (value.getReason()) {
            case PERMISSION_DENIED, STALE_ROUTE, CLOCK_REGRESSION, CONFLICT, PROTECTED, CAPACITY ->
                value.getReason();
            case TENANT_CAPACITY -> {
                if (!original.getAcquireFresh().hasTenantPermit()) {
                    throw new IllegalArgumentException("Tenant capacity rejection without a tenant permit");
                }
                yield value.getReason();
            }
            case REASON_UNSPECIFIED, UNRECOGNIZED -> throw new IllegalArgumentException(message);
        };
    }

    static CoordinatorMembershipOutcome.Rejection coordinatorMembershipRejection(
            CoordinatorMembershipOutcome value, CoordinatorMembershipMutationRequest action, String message) {
        var reason = value.getReason();
        return switch (reason) {
            case BASELINE_SUPERSEDED -> {
                if (action.getActionCase() != CoordinatorMembershipMutationRequest.ActionCase.MARK_READY
                        && action.getActionCase()
                                != CoordinatorMembershipMutationRequest.ActionCase.COMMIT_INVALIDATION) {
                    throw new IllegalArgumentException(message);
                }
                yield reason;
            }
            case PERMISSION_DENIED, STALE_ROUTE, CLOCK_REGRESSION, CONFLICT, FENCED, INVALID_TRANSITION, CAPACITY ->
                reason;
            case REJECTION_UNSPECIFIED, UNRECOGNIZED -> throw new IllegalArgumentException(message);
        };
    }

    static WorkerMutationRejected.Reason workerMutationRejection(WorkerMutationRejected value, String message) {
        return switch (value.getReason()) {
            case STALE_ROUTE, FENCED, ABSENT, CONFLICT, CAPACITY, QUALIFICATION_MISMATCH, INVALID_TRANSITION ->
                value.getReason();
            case REASON_UNSPECIFIED, UNRECOGNIZED -> throw new IllegalArgumentException(message);
        };
    }

    static TaskWindowUnavailable.Reason taskWindowUnavailable(TaskWindowUnavailable value, String message) {
        return switch (value.getReason()) {
            case STALE_ROUTE, PERMISSION_DENIED, CONFLICT, CAPACITY, STALE_OWNER_FENCE, STALE_SCOPE_FENCE,
                    CLOCK_REGRESSION, DRAIN_UNPROVEN, UNKNOWN_OUTCOME, WINDOW_CLOSED, EXPIRED, NO_QUORUM,
                    DEADLINE, UNAVAILABLE, STALE_ATTEMPT -> value.getReason();
            case REASON_UNSPECIFIED, UNRECOGNIZED -> throw new IllegalArgumentException(message);
        };
    }

    static RootRecoveryUnavailableReason rootRecoveryUnavailable(RootRecoveryUnavailable value, String message) {
        return switch (value.getReason()) {
            case ROOT_RECOVERY_UNAVAILABLE_REASON_NO_QUORUM,
                    ROOT_RECOVERY_UNAVAILABLE_REASON_STALE_ROUTE,
                    ROOT_RECOVERY_UNAVAILABLE_REASON_PERMISSION_DENIED,
                    ROOT_RECOVERY_UNAVAILABLE_REASON_DEADLINE,
                    ROOT_RECOVERY_UNAVAILABLE_REASON_CONFLICT,
                    ROOT_RECOVERY_UNAVAILABLE_REASON_CAPACITY,
                    ROOT_RECOVERY_UNAVAILABLE_REASON_ARCHIVE_UNAVAILABLE,
                    ROOT_RECOVERY_UNAVAILABLE_REASON_UNAVAILABLE -> value.getReason();
            case ROOT_RECOVERY_UNAVAILABLE_REASON_UNSPECIFIED, UNRECOGNIZED ->
                    throw new IllegalArgumentException(message);
        };
    }
}
