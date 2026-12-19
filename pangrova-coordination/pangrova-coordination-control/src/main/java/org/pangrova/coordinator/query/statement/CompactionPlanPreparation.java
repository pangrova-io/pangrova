package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import java.time.Duration;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * One run-owned resumable, metadata-only planning traversal. The coordinator
 * retains only its provider cursor and a bounded page window; the provider continues to
 * enforce its own bounded metadata inventory. Every produced page is recorded
 * under the existing durable authority. A restart opens the original provider
 * cursor at zero and observes identical pages before extending that prefix.
 * Neither a pause nor a close creates, retires, or settles a Worker attempt.
 */
@Internal
public final class CompactionPlanPreparation implements AutoCloseable {
    private final CompactionPlan plan;
    private final CompactionMaintenance connector;
    private final CompactionPageAuthority authority;
    private final LongSupplier monotonicNanos;
    private CompactionMaintenance.PlanPageCursor source;
    private CompactionPageAuthority.PlanPreparation preparation;
    private CompactionPlanPage.Cursor expected;
    private boolean complete;
    private boolean reopenRequired;

    /** Borrows the existing admitted plan, format invocation and page authority. */
    public CompactionPlanPreparation(CompactionPlan plan, CompactionMaintenance connector,
            CompactionPageAuthority authority) {
        this(plan, connector, authority, System::nanoTime);
    }

    CompactionPlanPreparation(CompactionPlan plan, CompactionMaintenance connector,
            CompactionPageAuthority authority, LongSupplier monotonicNanos) {
        this.plan = Objects.requireNonNull(plan);
        this.connector = Objects.requireNonNull(connector);
        this.authority = Objects.requireNonNull(authority);
        this.monotonicNanos = Objects.requireNonNull(monotonicNanos);
    }

    /**
     * Returns true only when this visit consumed a metadata quantum. The caller
     * must immediately continue planning, not wait for a Worker or issue one;
     * even the terminal metadata page yields before a separate issuance visit.
     * The first complete metadata action may exceed a time quantum. Its original
     * owner checkpoint and the provider's inventory budgets remain effective.
     * Providers without a cursor retain their existing complete traversal.
     */
    public boolean prepareVisit(CompactionPlanPage.Cursor requested, int pageLimit,
            Duration elapsedLimit, Runnable requireAuthority) {
        if (!plan.equals(requested.plan())) {
            throw new IllegalArgumentException("Compaction preparation requires its original plan");
        }
        long quantum = CompactionPageExecution.requireVisitBounds(pageLimit, elapsedLimit);
        long started = monotonicNanos.getAsLong();
        try {
            requireAuthority.run();
            if (complete) return false;
            if (reopenRequired) {
                close();
                reopenRequired = false;
            }
            if (!openIfNeeded(requested, requireAuthority)) return false;
            consumeQuantum(pageLimit, started, quantum, requireAuthority);
            return true;
        } catch (RuntimeException | Error failure) {
            reopenRequired = true;
            try {
                close();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private boolean openIfNeeded(CompactionPlanPage.Cursor requested, Runnable requireAuthority) {
        if (source != null) return true;
        var issued = authority.load(requested);
        if (issued.isPresent()) {
            if (!requested.equals(issued.orElseThrow().issued().page().cursor())) {
                throw new IllegalStateException("Compaction preparation observed a different issued cursor");
            }
            // An exact issuance already passed the metadata admission boundary. Do not
            // point-read it again on every pending Worker visit; execution still rechecks
            // the live fence and loads each original attempt or settlement independently.
            complete = true;
            return false;
        }
        var durable = authority.planPreparation(plan);
        if (durable.isEmpty() || durable.orElseThrow().sealed()) {
            complete = true;
            return false;
        }
        var opened = connector.openPlanCursor(plan, requireAuthority);
        if (opened.isEmpty()) {
            complete = true;
            return false;
        }
        source = opened.orElseThrow();
        preparation = durable.orElseThrow();
        expected = CompactionPlanPage.Cursor.start(plan);
        return true;
    }

    private void consumeQuantum(int pageLimit, long started, long quantum, Runnable requireAuthority) {
        int limit = CompactionPageAuthority.windowPageLimit(expected, Math.min(16, pageLimit));
        var pages = new java.util.ArrayList<CompactionPlanPage>(limit);
        var cursor = expected;
        for (int index = 0; index < limit; index++) {
            if (index > 0 && monotonicNanos.getAsLong() - started >= quantum) break;
            requireAuthority.run();
            var page = source.next(requireAuthority);
            if (!cursor.equals(page.cursor())) {
                throw new IllegalStateException("Provider preparation differs from the original cursor chain");
            }
            pages.add(page);
            requireAuthority.run();
            if (page.next().isEmpty()) break;
            cursor = page.next().orElseThrow();
        }
        preparation.appendWindow(pages);
        requireAuthority.run();
        var next = pages.get(pages.size() - 1).next();
        if (next.isEmpty()) {
            if (!preparation.sealed()) {
                throw new IllegalStateException("Original compaction metadata preparation is incomplete");
            }
            close();
            complete = true;
        } else {
            expected = next.orElseThrow();
        }
    }

    /** Retains the resource if joining it fails, so the owner may retry closure before yielding. */
    @Override
    public void close() {
        if (source != null) {
            source.close();
            source = null;
        }
        preparation = null;
        expected = null;
    }
}
