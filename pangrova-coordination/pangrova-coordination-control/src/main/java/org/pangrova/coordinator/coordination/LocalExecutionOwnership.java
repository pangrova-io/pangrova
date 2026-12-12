package org.pangrova.coordinator.coordination;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore.QueryAcquisition;

import java.util.Optional;
import java.util.function.Predicate;

/** Local execution lease lifecycle without process election, configuration or shutdown control. */
public interface LocalExecutionOwnership {
    Optional<QueryAcquisition> acquireQueryOwnership(String executionId, String coordinatorId, String tenantId);

    ExecutionAnchor requireExecutionAnchor(String executionId);

    boolean validateDurableExecutionToken(String executionId, long fencingToken);

    boolean releaseQueryOwnership(String executionId, String coordinatorId);

    boolean releaseLocallyDrainedQuery(ExecutionAnchor anchor, Optional<Predicate<ExecutionAnchor>> durableRetirement);

    boolean isQueryRetired(String executionId);

    boolean yieldExecution(ExecutionAnchor anchor);
}
