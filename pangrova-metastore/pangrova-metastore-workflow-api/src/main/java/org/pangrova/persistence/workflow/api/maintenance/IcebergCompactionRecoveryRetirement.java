package org.pangrova.persistence.workflow.api.maintenance;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

/** Original Iceberg Worker compaction recovery decisions; only confirmation can authorize retirement. */
@Experimental
public interface IcebergCompactionRecoveryRetirement {
    /** Advisory observation of the retained original admission, not a current table-name lookup. */
    boolean ownsOriginal(ExecutionAnchor claim);

    /** Advisory observation that the original final page has durable drain and output evidence. */
    boolean awaitsPublication(ExecutionAnchor claim);

    /** Confirms terminal retirement under the exact original successor fence. */
    boolean confirmTerminal(ExecutionAnchor claim);

    /** Confirms unstarted retirement only when the original authority proves absence of physical work. */
    boolean confirmUnstarted(ExecutionAnchor claim);
}
