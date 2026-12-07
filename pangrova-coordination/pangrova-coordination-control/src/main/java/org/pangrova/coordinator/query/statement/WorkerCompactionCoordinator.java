package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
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
    private final TaskDispatcher transport;
    private final CompactionPageAuthority pages;
    private final WorkerSelector workers;
    private final WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants;
    private final LongSupplier controlEpoch;
    private final Clock clock;

    /** Installs the sole ordinary distributed compaction coordinator and report route. */
    public WorkerCompactionCoordinator(TaskDispatcher transport, QueryStateJournal journal,
            RecoveredTaskDrainJournal recovered, CompactionWorkerTaskAuthority authority,
            CompactionPageAuthority pages, CoordinatorTaskTracker tracker, TaskStatusReceiver reports,
            WorkerSelector workers, WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants,
            LongSupplier controlEpoch, Clock clock) {
        this.pages = Objects.requireNonNull(pages);
        this.transport = Objects.requireNonNull(transport);
        this.workers = Objects.requireNonNull(workers);
        this.grants = Objects.requireNonNull(grants);
        this.controlEpoch = Objects.requireNonNull(controlEpoch);
        this.clock = Objects.requireNonNull(clock);
        stages = new WorkerCompactionStageDispatcher(transport, journal, recovered, authority, tracker);
        // Install the same durable stage owner before allowing the actual scheduler to dispatch.
        Objects.requireNonNull(reports).setCompactionStageReports(new CompactionStageReports(tracker, stages));
    }

    /**
     * Records the already reserved execution identity before any format planning or dispatch.
     * The host owns the actual existing table lease and query execution anchor.
     */
    public org.pangrova.table.api.maintenance.TableMaintenanceRun admitRecordedRun(RecordedRun context,
            org.pangrova.table.api.ownership.TableControlRecord table,
            org.pangrova.table.api.enums.MaintenanceOperation operation, String mode, String version,
            TableIdentity physical, CompactionPlan.Budget budget, Instant deadline) {
        if (!operation.isCompaction() || !table.schema().equals(context.schema())
                || !table.table().equals(context.table()) || version.isBlank()
                || !deadline.isAfter(clock.instant())) {
            throw new IllegalArgumentException("Worker compaction requires the exact admitted table and deadline");
        }
        var anchor = context.coordination().requireExecutionAnchor(context.runId().toString());
        var current = context.leases().currentHolder("table-maintenance:" + table.tableId())
                .orElseThrow(() -> new IllegalStateException("Compaction table lease is absent"));
        if (!context.lease().leaseKey().equals(current.leaseKey())
                || !context.lease().holderId().equals(current.holderId())
                || context.lease().epoch() != current.epoch()
                || !context.coordination().validateDurableExecutionToken(anchor.executionId(), anchor.fencingToken())) {
            throw new IllegalStateException("Compaction admission ownership is no longer held");
        }
        context.requireAuthority().run();
        if (context.history().findPendingWorkerCompaction(table.tableId()).isPresent()) {
            throw new IllegalStateException("An original Worker compaction already requires continuation");
        }
        var admission = WorkerCompactionRunAdmission.capture(budget, deadline, context.catalog(), physical,
                context.schema(), context.table(), anchor, context.security());
        return context.history().admitRun(context.runId(), table, operation, mode, version,
                context.security().getPrincipal(), admission.details(context.security().getTenantId(), current));
    }

    /**
     * Reopens real persisted Worker maintenance under the same live table lease and
     * process-owned execution anchor. The format recomputes its original repeatable plan
     * from the exact source version and persisted budget before any dispatch.
     */
    public WorkerCompactionRunExecution openRecordedExecution(RecordedRun context,
            CompactionMaintenance connector, TableIdentity admittedTable, int maxWorkerActionsPerVisit) {
        var run = context.history().requireRun(context.runId());
        var admission = WorkerCompactionRunAdmission.reopen(run);
        admission.requireTable(admittedTable, context.schema(), context.table());
        var anchor = context.coordination().requireExecutionAnchor(run.runId().toString());
        Runnable requireOwned = () -> {
            var current = context.leases().currentHolder("table-maintenance:" + run.tableId())
                    .orElseThrow(() -> new IllegalStateException("Original compaction table lease is absent"));
            admission.requireOriginal(run, current, context.catalog(), anchor, context.security());
            if (!context.coordination().validateDurableExecutionToken(anchor.executionId(), anchor.fencingToken())) {
                throw new IllegalStateException("Original compaction execution is no longer owned");
            }
            context.requireAuthority().run();
        };
        requireOwned.run();
        var original = admission.requireOriginal(run, context.lease(), context.catalog(), anchor, context.security());
        var plan = connector.plan(original, admittedTable, admission.budget(), requireOwned);
        if (!original.equals(plan.run()) || !admittedTable.equals(plan.table())
                || !admission.budget().equals(plan.budget())) {
            throw new IllegalStateException("Compaction planning changed the original admission");
        }
        requireOwned.run();
        return new WorkerCompactionRunExecution(plan,
                open(plan, connector, context.catalog(), context.schema(), context.table(), anchor,
                        context.security(), admission.deadline(), maxWorkerActionsPerVisit),
                connector, pages, requireOwned);
    }

    /** Host-owned exact maintenance identity and actual existing authorities; no fallback. */
    public record RecordedRun(java.util.UUID runId, TableControlMaintenanceService history, DistributedLease leases,
            LeaseEntry lease, HighAvailabilityCoordinationService coordination, CatalogExecutionBinding catalog,
            String schema, String table, SecurityContext security, Runnable requireAuthority) {}

    /** Opens the actual bounded run and publication continuation under the borrowed live ownership. */
    public WorkerCompactionRunExecution openExecution(CompactionPlan plan, CompactionMaintenance connector,
            CatalogExecutionBinding catalog, String schema, String table, ExecutionAnchor anchor,
            SecurityContext security, Instant deadline, int maxWorkerActionsPerVisit) {
        return new WorkerCompactionRunExecution(plan,
                open(plan, connector, catalog, schema, table, anchor, security, deadline, maxWorkerActionsPerVisit),
                connector, pages);
    }

    /** Opens the lower-level scheduler for a host-owned original plan. */
    public WorkerCompactionRunScheduler open(CompactionPlan plan, CompactionMaintenance connector,
            CatalogExecutionBinding catalog, String schema, String table, ExecutionAnchor anchor,
            SecurityContext security, Instant deadline, int maxWorkerActionsPerVisit) {
        var selector = new WorkerCompactionAdmissionSelector(workers, transport, grants, anchor, security, deadline,
                controlEpoch, clock);
        var executor = new WorkerCompactionStageExecutor(stages, catalog, schema, table, anchor,
                selector, maxWorkerActionsPerVisit);
        return new WorkerCompactionRunScheduler(plan, connector, pages, executor);
    }
}
