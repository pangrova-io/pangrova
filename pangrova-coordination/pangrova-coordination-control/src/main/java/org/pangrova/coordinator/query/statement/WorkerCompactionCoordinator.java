package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.coordinator.coordination.LocalExecutionOwnership;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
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
import org.pangrova.protocol.maintenance.CompactionStageReadBudget;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongSupplier;
import java.util.function.Consumer;

/**
 * Explicit qualified Coordinator composition of the existing task and maintenance authorities.
 * One dispatcher owns issuance, replay and ordinary Worker report delivery. The caller owns
 * the actual durable execution anchor and maintenance run recovery, not this composition.
 */
@Internal
public final class WorkerCompactionCoordinator {
    private final Consumer<Consumer<String>> reportRoute;
    private final RunFactory runs;
    private final Clock clock;

    /** Prepares the durable stage route without changing the running report receiver. */
    public WorkerCompactionCoordinator(TaskDispatcher transport, QueryStateJournal journal,
            RecoveredTaskDrainJournal recovered, CompactionWorkerTaskAuthority authority,
            CompactionPageAuthority pages, CoordinatorTaskTracker tracker, TaskStatusReceiver reports,
            WorkerSelector workers, WorkerCompactionAdmissionSelector.QualifiedGrantPolicy grants,
            LongSupplier controlEpoch, Clock clock) {
        Objects.requireNonNull(pages);
        Objects.requireNonNull(transport);
        Objects.requireNonNull(workers);
        Objects.requireNonNull(grants);
        Objects.requireNonNull(controlEpoch);
        this.clock = Objects.requireNonNull(clock);
        Objects.requireNonNull(reports);
        var stages = new WorkerCompactionStageDispatcher(transport, journal, recovered, authority, tracker);
        reportRoute = progress ->
                reports.setCompactionStageReports(new CompactionStageReports(tracker, stages, progress));
        // A bounded continuation shares one exact page authority for scheduling and publication.
        // The coordinator only owns construction, not independent access to that authority.
        runs = (plan, connector, context, anchor, admission, maxWorkerActionsPerVisit, stageReads, requireOwned) -> {
            var selector = new WorkerCompactionAdmissionSelector(workers, transport, grants, anchor,
                    context.security(), admission.deadline(), controlEpoch, clock, stageReads);
            var executor = new WorkerCompactionStageExecutor(stages, context.catalog(), context.schema(),
                    context.table(), anchor, selector, maxWorkerActionsPerVisit);
            var scheduler = new WorkerCompactionRunScheduler(plan, connector, pages, executor);
            return new WorkerCompactionRunExecution(plan, scheduler, connector, pages, requireOwned);
        };
    }

    /** Called only when the shared SQL/scheduler owner installs its qualified host. */
    void installReportRoute(java.util.function.Consumer<String> progress) {
        reportRoute.accept(progress);
    }

    /**
     * Records the already reserved execution identity before any format planning or dispatch.
     * The host owns the actual existing table lease and query execution anchor.
     */
    org.pangrova.table.api.maintenance.TableMaintenanceRun admitRecordedRun(RecordedRun context,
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
    WorkerCompactionRunExecution openRecordedExecution(RecordedRun context,
            CompactionMaintenance connector, TableIdentity admittedTable, int maxWorkerActionsPerVisit,
            Optional<CompactionStageReadBudget> stageReads) {
        var run = context.history().requireRun(context.runId());
        var admission = WorkerCompactionRunAdmission.reopen(run);
        admission.requireTable(admittedTable, context.schema(), context.table());
        var anchor = context.coordination().requireExecutionAnchor(run.runId().toString());
        if (!connector.settlesDurableNoRewrite()) {
            // A Worker run can prove an empty terminal page durably. Without the format's own
            // settlement of that page the run could never publish, so the host refuses the
            // format before planning or issuing any Worker action.
            throw new IllegalStateException("Original Worker compaction requires a format that settles its"
                    + " durable no-rewrite terminal: " + connector.getClass().getName());
        }
        Runnable requireOwned = originalCheckpoint(context, run, admission, anchor);
        requireOwned.run();
        var original = admission.requireOriginal(run, context.lease(), context.catalog(), anchor, context.security());
        var plan = connector.plan(original, admittedTable, admission.budget(), requireOwned);
        if (!original.equals(plan.run()) || !admittedTable.equals(plan.table())
                || !admission.budget().equals(plan.budget())) {
            throw new IllegalStateException("Compaction planning changed the original admission");
        }
        requireOwned.run();
        return runs.open(plan, connector, context, anchor, admission, maxWorkerActionsPerVisit,
                stageReads, requireOwned);
    }

    static Runnable originalCheckpoint(RecordedRun context,
            org.pangrova.table.api.maintenance.TableMaintenanceRun run, WorkerCompactionRunAdmission admission,
            ExecutionAnchor anchor) {
        return () -> {
            var current = context.leases().currentHolder("table-maintenance:" + run.tableId())
                    .orElseThrow(() -> new IllegalStateException("Original compaction table lease is absent"));
            admission.requireOriginal(run, current, context.catalog(), anchor, context.security());
            if (!context.coordination().validateDurableExecutionToken(anchor.executionId(), anchor.fencingToken())) {
                throw new IllegalStateException("Original compaction execution is no longer owned");
            }
            context.requireAuthority().run();
        };
    }

    /** Host-owned exact maintenance identity and actual existing authorities; no fallback. */
    record RecordedRun(java.util.UUID runId, TableControlMaintenanceService history, DistributedLease leases,
            LeaseEntry lease, LocalExecutionOwnership coordination, CatalogExecutionBinding catalog,
            String schema, String table, SecurityContext security, Runnable requireAuthority) {}

    /** Composes a scheduler and exact publication continuation over one original admitted plan. */
    @FunctionalInterface
    private interface RunFactory {
        WorkerCompactionRunExecution open(CompactionPlan plan, CompactionMaintenance connector, RecordedRun context,
                ExecutionAnchor anchor, WorkerCompactionRunAdmission admission, int maxWorkerActionsPerVisit,
                Optional<CompactionStageReadBudget> stageReads, Runnable requireOwned);
    }
}
