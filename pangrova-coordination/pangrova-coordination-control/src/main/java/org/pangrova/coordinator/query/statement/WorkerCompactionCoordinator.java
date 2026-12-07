package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.coordinator.query.task.CompactionStageReports;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.coordinator.scheduler.TaskDispatcher;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal;
import org.pangrova.persistence.workflow.api.maintenance.CompactionWorkerTaskAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * Explicit qualified Coordinator composition of the existing task and maintenance authorities.
 * One dispatcher owns issuance, replay and ordinary Worker report delivery. The caller owns
 * the actual durable execution anchor and maintenance run recovery, not this composition.
 */
@Internal
public final class WorkerCompactionCoordinator {
    private final WorkerCompactionStageDispatcher stages;
    private final CompactionPageAuthority pages;
    private final WorkerSelector workers;
    private final WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants;
    private final LongSupplier controlEpoch;
    private final Clock clock;

    public WorkerCompactionCoordinator(TaskDispatcher transport, QueryStateJournal journal,
            RecoveredTaskDrainJournal recovered, CompactionWorkerTaskAuthority authority,
            CompactionPageAuthority pages, CoordinatorTaskTracker tracker, TaskStatusReceiver reports,
            WorkerSelector workers, WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants,
            LongSupplier controlEpoch, Clock clock) {
        this.pages = Objects.requireNonNull(pages);
        this.workers = Objects.requireNonNull(workers);
        this.grants = Objects.requireNonNull(grants);
        this.controlEpoch = Objects.requireNonNull(controlEpoch);
        this.clock = Objects.requireNonNull(clock);
        stages = new WorkerCompactionStageDispatcher(transport, journal, recovered, authority, tracker);
        // Install the same durable stage owner before allowing the actual scheduler to dispatch.
        Objects.requireNonNull(reports).setCompactionStageReports(new CompactionStageReports(tracker, stages));
    }

    /** Opens the actual bounded run and publication continuation under the borrowed live ownership. */
    public WorkerCompactionRunExecution openExecution(CompactionPlan plan, CompactionMaintenance connector,
            CatalogExecutionBinding catalog, String schema, String table, ExecutionAnchor anchor,
            SecurityContext security, Instant deadline, int maxWorkerActionsPerVisit) {
        return new WorkerCompactionRunExecution(plan,
                open(plan, connector, catalog, schema, table, anchor, security, deadline, maxWorkerActionsPerVisit),
                connector, pages);
    }

    public WorkerCompactionRunScheduler open(CompactionPlan plan, CompactionMaintenance connector,
            CatalogExecutionBinding catalog, String schema, String table, ExecutionAnchor anchor,
            SecurityContext security, Instant deadline, int maxWorkerActionsPerVisit) {
        var selector = new WorkerCompactionAdmissionSelector(workers, grants, anchor, security, deadline,
                controlEpoch, clock);
        var executor = new WorkerCompactionStageExecutor(stages, catalog, schema, table, anchor,
                selector, maxWorkerActionsPerVisit);
        return new WorkerCompactionRunScheduler(plan, connector, pages, executor);
    }
}
