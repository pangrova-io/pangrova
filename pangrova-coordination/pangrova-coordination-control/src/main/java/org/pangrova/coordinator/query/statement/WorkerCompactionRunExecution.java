package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.coordinator.maintenance.CompactionPageExecution;
import org.pangrova.coordinator.maintenance.CompactionSettlementReplay;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.pangrova.table.api.maintenance.CompactionWorkStatistics;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Caller-owned bounded continuation and exact publication sequence for one admitted run.
 * Reopening starts from the original durable page chain, never a new group or local stage.
 * The caller retains its actual maintenance lease and execution anchor across visits.
 */
@Internal
public final class WorkerCompactionRunExecution {
    private final WorkerCompactionRunScheduler scheduler;
    private final CompactionMaintenance connector;
    private final CompactionPageAuthority pages;
    private final CompactionSettlementReplay settlements;
    private final Runnable requireOwned;
    private Optional<CompactionPlanPage.Cursor> next;
    private Optional<CompactionWorkStatistics> statistics = Optional.of(CompactionWorkStatistics.empty());
    private CompactionMaintenance.SettlementSource sealed;
    private CompactionMaintenance.Publication publication;
    private CompactionPlanPage noRewritePage;

    /** Opens a bounded continuation over the original plan. */
    public WorkerCompactionRunExecution(CompactionPlan plan, WorkerCompactionRunScheduler scheduler,
            CompactionMaintenance connector, CompactionPageAuthority pages) {
        this(plan, scheduler, connector, pages, () -> {});
    }

    WorkerCompactionRunExecution(CompactionPlan plan, WorkerCompactionRunScheduler scheduler,
            CompactionMaintenance connector, CompactionPageAuthority pages, Runnable requireOwned) {
        this.requireOwned = Objects.requireNonNull(requireOwned);
        this.scheduler = Objects.requireNonNull(scheduler);
        if (!Objects.requireNonNull(plan).equals(scheduler.plan())) {
            throw new IllegalArgumentException("Compaction continuation requires the original admitted plan");
        }
        this.connector = Objects.requireNonNull(connector);
        this.pages = Objects.requireNonNull(pages);
        this.settlements = new CompactionSettlementReplay(plan);
        this.next = Optional.of(CompactionPlanPage.Cursor.start(plan));
    }

    /** Processes at most one bounded scheduler quantum; pending input never implies completion. */
    public synchronized CompactionPageExecution.VisitProgress visit(int pageLimit, Duration elapsedLimit,
            Runnable requireAuthority) {
        if (next.isEmpty()) {
            throw new IllegalStateException("All original pages settled; publication is a separate owned operation");
        }
        var progress = scheduler.visit(next.orElseThrow(), pageLimit, elapsedLimit, owned(requireAuthority),
                this::acceptSettlement);
        if (!next.equals(progress.next())) {
            throw new IllegalStateException("Compaction continuation differs from its durable settled prefix");
        }
        return progress;
    }

    private void acceptSettlement(CompactionPageAuthority.State state) {
        settlements.append(state);
        var page = state.issued().page();
        if (page.cursor().ordinal() == 0 && page.groups().isEmpty() && page.next().isEmpty()) {
            noRewritePage = page;
        }
        next = page.next();
        try {
            statistics = statistics.map(total -> total.plus(state.workStatistics().orElseThrow()));
        } catch (ArithmeticException overflow) {
            statistics = Optional.empty();
        }
    }

    public synchronized boolean readyToPublish() { return next.isEmpty(); }

    public synchronized Optional<CompactionWorkStatistics> statistics() { return statistics; }

    /**
     * Deliberately separate from stage/drain visits. A lost publication acknowledgement
     * reuses the same sealed settlement source and the format's exact idempotent publication.
     */
    public synchronized CompactionMaintenance.Publication publish(Runnable requireAuthority) {
        if (!readyToPublish()) throw new IllegalStateException("Original compaction groups have not all settled");
        requireAuthority = owned(requireAuthority);
        requireAuthority.run();
        if (publication != null) return publication;
        if (sealed == null) sealed = settlements.seal(pages, requireAuthority);
        if (noRewritePage != null) {
            // Seal and replay even the no-work sequence. An in-memory empty list is not durable proof.
            sealed.visit(state -> {
                if (!state.page().equals(noRewritePage) || !state.receipts().isEmpty()) {
                    throw new IllegalStateException("Original no-rewrite settlement changed");
                }
            });
            connector.completeNoRewrite(scheduler.plan(), noRewritePage, requireAuthority);
            publication = new CompactionMaintenance.Publication(0, 0, false);
        } else {
            publication = Objects.requireNonNull(connector.publish(scheduler.plan(), sealed, requireAuthority),
                    "actual compaction publication");
        }
        return publication;
    }

    /** True only when the original first and terminal page proved there was no physical rewrite. */
    public synchronized boolean noRewrite() { return readyToPublish() && noRewritePage != null; }

    private Runnable owned(Runnable requireAuthority) {
        return () -> {
            requireOwned.run();
            requireAuthority.run();
        };
    }

}
