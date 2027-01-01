package org.pangrova.persistence.generation.api.execution;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.persistence.generation.api.execution.GenerationStageExecutionStore.PreparedPartition;

import java.time.Instant;
import java.util.function.Function;

/** The page planner consumes no DAG publication or exchange authority. */
@Internal
public interface GenerationPartitionPreparation {
    /**
     * Revalidates an issued lease and prepares local metadata inside the same current-authority transaction.
     * Input evidence must use that transaction; the callback must not perform network I/O.
     */
    <T> T prepareLeasedPartition(GenerationLease lease, Instant now, Function<PreparedPartition, T> prepare);
}
