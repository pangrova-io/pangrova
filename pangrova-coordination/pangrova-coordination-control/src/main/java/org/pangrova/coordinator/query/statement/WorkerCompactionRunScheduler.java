package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import java.time.Duration;
import java.util.Objects;

/**
 * Caller-driven visit to the exact admitted run, using the real Worker stage executor and
 * original page authority. No new scheduler threads, durable state, lease owner, or task
 * registry are introduced. An empty/pending visit is not maintenance completion or failure.
 *
 * <p>Production remains uninstalled until the qualified Worker/report route and resumable
 * run ownership are established. The caller owns the exact lease, resume cursor, budgets
 * and eventual publication; a completed visit is only evidence of stage settlement.</p>
 */
@Internal
public final class WorkerCompactionRunScheduler {
    private final CompactionPlan plan;
    private final CompactionMaintenance connector;
    private final CompactionPageAuthority authority;
    private final WorkerCompactionStageExecutor stages;
    private final CompactionPlanPreparation preparation;

    /** Composes the admitted plan, original authority and already qualified stage dispatch port. */
    public WorkerCompactionRunScheduler(CompactionPlan plan, CompactionMaintenance connector,
            CompactionPageAuthority authority, WorkerCompactionStageExecutor stages) {
        this.plan = Objects.requireNonNull(plan, "plan");
        this.connector = Objects.requireNonNull(connector, "connector");
        this.authority = Objects.requireNonNull(authority, "page authority");
        this.stages = Objects.requireNonNull(stages, "Worker stage executor");
        stages.requireRun(plan);
        preparation = new CompactionPlanPreparation(plan, connector, authority);
    }

    /**
     * Advances a bounded logical prefix. A restart may replay the original cursor from the
     * existing authority without redispatching or advancing past unfinished Worker attempts.
     */
    public CompactionPageExecution.VisitProgress visit(CompactionPlanPage.Cursor requested, int pageLimit,
            Duration elapsedLimit, Runnable requireAuthority) {
        return visit(requested, pageLimit, elapsedLimit, requireAuthority, ignored -> {});
    }

    CompactionPlan plan() { return plan; }

    /** True only while this exact pending page still has original groups not visited in the current sweep. */
    boolean hasUnvisitedPendingGroups(CompactionPageExecution.VisitProgress progress) {
        return progress.pending() && progress.next().filter(stages::hasUnvisitedPendingGroups).isPresent();
    }

    CompactionPageExecution.VisitProgress visit(CompactionPlanPage.Cursor requested, int pageLimit,
            Duration elapsedLimit, Runnable requireAuthority,
            java.util.function.Consumer<CompactionPageAuthority.State> onSettled) {
        if (!plan.equals(requested.plan())) {
            throw new IllegalArgumentException("Compaction visitor requires its original admitted plan");
        }
        if (preparation.prepareVisit(requested, pageLimit, elapsedLimit, requireAuthority)) {
            return CompactionPageExecution.preparing(requested);
        }
        var execution = CompactionPageExecution.withDeferredStages(
                connector, authority, stages.forVisit(elapsedLimit));
        return execution.advanceAvailableBatch(requested, pageLimit, elapsedLimit, requireAuthority, onSettled);
    }

    /** The original run owner joins provider metadata resources before releasing its ownership. */
    void closePreparation() { preparation.close(); }
}
