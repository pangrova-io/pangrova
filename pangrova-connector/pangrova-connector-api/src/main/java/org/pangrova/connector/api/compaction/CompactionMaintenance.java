package org.pangrova.connector.api.compaction;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;

/**
 * Metadata-only planning and isolated staging on one already authorized table.
 * Format adapters own canonical layout identities, disjoint input inventories,
 * native/object reads, commit semantics and durable publication decisions.
 *
 * <p>This experimental contract does not enable SQL or scheduled execution.
 * Staging is not publication, and cancellation is not proof of physical drain.</p>
 */
@Experimental
public interface CompactionMaintenance {

    /** Captures the immutable source and repeatable plan identity without reading table rows. */
    CompactionPlan plan(ConnectorMaintenanceRun run, CompactionPlan.Budget budget, Runnable requireAuthority);

    /** Returns one repeatable, bounded metadata page from the exact admitted plan. */
    CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable requireAuthority);

    /** Stages only one group's exact input on an admitted Worker; does not commit or delete source data. */
    CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive);
}
