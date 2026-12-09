package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.pangrova.table.api.maintenance.CompactionWorkStatistics;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import javax.annotation.concurrent.GuardedBy;

/**
 * Caller-owned bounded continuation and exact publication sequence for one admitted run.
 * Reopening starts from the original durable page chain, never a new group or local stage.
 * The caller retains its actual maintenance lease and execution anchor across visits.
 * A visit or publication owns the continuation exclusively. A concurrent or reentrant caller
 * cannot start another operation; no connector, Worker, or authority I/O runs under the monitor.
 */
@Internal
@ThreadSafe
public final class WorkerCompactionRunExecution {
    private final WorkerCompactionRunScheduler scheduler;
    private final CompactionMaintenance connector;
    private final CompactionPageAuthority pages;
    private final CompactionSettlementReplay settlements;
    private final Runnable requireOwned;
    @GuardedBy("this")
    private Optional<CompactionPlanPage.Cursor> next;
    @GuardedBy("this")
    private Optional<CompactionWorkStatistics> statistics = Optional.of(CompactionWorkStatistics.empty());
    @GuardedBy("this")
    private boolean inProgress;
    @GuardedBy("this")
    private CompactionSettlementReplay.Sealed sealed;
    @GuardedBy("this")
    private CompactionMaintenance.Publication publication;
    @GuardedBy("this")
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
    public CompactionPageExecution.VisitProgress visit(int pageLimit, Duration elapsedLimit,
            Runnable requireAuthority) {
        CompactionPlanPage.Cursor start;
        synchronized (this) {
            start = next.orElseThrow(() ->
                    new IllegalStateException("All original pages settled; publication is a separate owned operation"));
            beginOperation();
        }
        try {
            var progress = scheduler.visit(start, pageLimit, elapsedLimit, owned(requireAuthority),
                    this::acceptSettlement);
            synchronized (this) {
                if (!next.equals(progress.next())) {
                    throw new IllegalStateException("Compaction continuation differs from its durable settled prefix");
                }
            }
            return progress;
        } finally {
            endOperation();
        }
    }

    /** Caller-owned scheduling hint after a visit, never another admission or settlement authority. */
    synchronized boolean shouldWaitForWorker(CompactionPageExecution.VisitProgress progress) {
        if (inProgress || !next.equals(progress.next())) {
            throw new IllegalStateException("Compaction wait requires the just-completed continuation");
        }
        return progress.pending() && !scheduler.hasUnvisitedPendingGroups(progress);
    }

    /** Joins any invocation-owned provider planning resources before the host yields ownership. */
    void closePreparation() {
        synchronized (this) {
            beginOperation();
        }
        try {
            scheduler.closePreparation();
        } finally {
            endOperation();
        }
    }

    private synchronized void acceptSettlement(CompactionPageAuthority.State state) {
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

    /** Actual connector result only; a durable terminal alone cannot supply publication counts. */
    synchronized Optional<CompactionMaintenance.Publication> acknowledgedPublication() {
        return Optional.ofNullable(publication);
    }

    /**
     * Deliberately separate from stage/drain visits. A lost publication acknowledgement
     * reuses the sealed settlement digest with the current visitor fence and the format's idempotent publication.
     */
    public CompactionMaintenance.Publication publish(Runnable requireAuthority) {
        CompactionMaintenance.Publication previous;
        CompactionPlanPage emptyPage;
        synchronized (this) {
            if (next.isPresent()) throw new IllegalStateException("Original compaction groups have not all settled");
            beginOperation();
            previous = publication;
            emptyPage = noRewritePage;
        }
        try {
            var fence = owned(requireAuthority);
            fence.run();
            if (previous != null) return previous;
            CompactionMaintenance.SettlementSource source;
            synchronized (this) {
                if (sealed == null) sealed = settlements.seal(pages);
                source = sealed.open(fence);
            }
            CompactionMaintenance.Publication result;
            if (emptyPage != null) {
                // Even no-work is proved by the durable sequence, never by an in-memory empty list.
                source.visit(state -> {
                    if (!state.page().equals(emptyPage) || !state.receipts().isEmpty()) {
                        throw new IllegalStateException("Original no-rewrite settlement changed");
                    }
                });
                connector.completeNoRewrite(scheduler.plan(), emptyPage, fence);
                result = new CompactionMaintenance.Publication(0, 0, false);
            } else {
                result = Objects.requireNonNull(connector.publish(scheduler.plan(), source, fence),
                        "actual compaction publication");
            }
            synchronized (this) {
                publication = result;
            }
            return result;
        } finally {
            endOperation();
        }
    }

    private synchronized void beginOperation() {
        if (inProgress) throw new IllegalStateException("Original compaction already has an active operation");
        inProgress = true;
    }

    private synchronized void endOperation() { inProgress = false; }

    /** True only when the original first and terminal page proved there was no physical rewrite. */
    public synchronized boolean noRewrite() { return readyToPublish() && noRewritePage != null; }

    private Runnable owned(Runnable requireAuthority) {
        return () -> {
            requireOwned.run();
            requireAuthority.run();
        };
    }

}
