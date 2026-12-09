package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.coordinator.maintenance.CompactionPageExecution;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/**
 * Bounded visit to one already issued page of actual Worker stage attempts.
 * This internal candidate is not a production admission or a new owner. The
 * caller must supply the current execution anchor and qualified Worker placement.
 */
@Internal
public final class WorkerCompactionStageExecutor implements CompactionPageExecution.DeferredStageExecutor {
    private final WorkerCompactionStageDispatcher dispatcher;
    private final CatalogExecutionBinding catalog;
    private final String schema;
    private final String table;
    private final ExecutionAnchor anchor;
    private final AdmissionSelector selector;
    private final int maxActionsPerVisit;
    private final LongSupplier monotonicNanos;
    private PageProgress current;

    /** Binds the caller-owned run context and bounded visit policy to the existing dispatcher. */
    public WorkerCompactionStageExecutor(WorkerCompactionStageDispatcher dispatcher,
            CatalogExecutionBinding catalog, String schema, String table, ExecutionAnchor anchor,
            AdmissionSelector selector, int maxActionsPerVisit) {
        this(dispatcher, catalog, schema, table, anchor, selector, maxActionsPerVisit, System::nanoTime);
    }

    WorkerCompactionStageExecutor(WorkerCompactionStageDispatcher dispatcher,
            CatalogExecutionBinding catalog, String schema, String table, ExecutionAnchor anchor,
            AdmissionSelector selector, int maxActionsPerVisit, LongSupplier monotonicNanos) {
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher");
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.schema = Objects.requireNonNull(schema, "schema");
        this.table = Objects.requireNonNull(table, "table");
        this.anchor = Objects.requireNonNull(anchor, "execution anchor");
        this.selector = Objects.requireNonNull(selector, "qualified admission selector");
        if (maxActionsPerVisit <= 0) {
            throw new IllegalArgumentException("Compaction scheduler visit requires a positive action limit");
        }
        this.maxActionsPerVisit = maxActionsPerVisit;
        this.monotonicNanos = Objects.requireNonNull(monotonicNanos, "monotonic clock");
    }

    void requireRun(CompactionPlan plan) {
        if (!plan.run().runId().toString().equals(anchor.executionId())) {
            throw new IllegalArgumentException("Compaction plan differs from its actual execution anchor");
        }
    }

    @Override
    public Optional<List<CompactionStage.Receipt>> stageOrReplayAvailable(
            CompactionPageAuthority.Issued issued, Runnable requireAuthority) {
        return forVisit(Duration.ofNanos(Long.MAX_VALUE)).stageOrReplayAvailable(issued, requireAuthority);
    }

    /** One action and elapsed budget spans every group and page in the scheduler quantum. */
    CompactionPageExecution.DeferredStageExecutor forVisit(Duration elapsedLimit) {
        long quantum = Objects.requireNonNull(elapsedLimit, "elapsed limit").toNanos();
        if (quantum <= 0) throw new IllegalArgumentException("Compaction elapsed limit must be positive");
        var budget = new VisitBudget(maxActionsPerVisit);
        long started = monotonicNanos.getAsLong();
        // Always allow the first complete group operation. Yield only between groups;
        // expiry cannot cancel a dispatched task, infer a drain, or advance the page.
        BooleanSupplier canBeginGroup = () -> budget.remaining == maxActionsPerVisit
                || monotonicNanos.getAsLong() - started < quantum;
        return (issued, requireAuthority) -> stagePage(issued, requireAuthority, budget, canBeginGroup);
    }

    /** A partial finite sweep has never visited every currently pending original group. */
    synchronized boolean hasUnvisitedPendingGroups(CompactionPlanPage.Cursor cursor) {
        return current != null && current.issued.page().cursor().equals(cursor)
                && current.unvisited > 0 && !current.pending.isEmpty();
    }

    private synchronized Optional<List<CompactionStage.Receipt>> stagePage(
            CompactionPageAuthority.Issued issued, Runnable requireAuthority, VisitBudget budget,
            BooleanSupplier canBeginGroup) {
        requireRun(issued.page().cursor().plan());
        requireAuthority.run();
        if (current == null || !current.issued.page().cursor().equals(issued.page().cursor())) {
            current = new PageProgress(issued);
        } else if (!current.issued.equals(issued)) {
            throw new IllegalStateException("Compaction pending page differs from its original issuance");
        }

        // Start a new finite sweep on a later visit only after the previous sweep completed.
        // Split it across visit budgets without revisiting an already checked pending group.
        // The host can continue unvisited work immediately, but a completed sweep must yield.
        if (current.unvisited == 0) current.unvisited = current.pending.size();
        int allowance = Math.min(budget.remaining, current.unvisited);
        for (int i = 0; i < allowance; i++) {
            requireAuthority.run();
            if (!canBeginGroup.getAsBoolean() || !budget.take()) break;
            int index = current.pending.getFirst();
            var attempt = issued.attempts().get(index);
            var work = new CompactionStageCodec.Work(catalog, schema, table,
                    issued.page().cursor().ordinal(), attempt);
            var action = new VisitBudget(1);
            var receipt = dispatcher.advanceOwned(work, anchor,
                    () -> action.take() ? selector.select(work) : Optional.empty(),
                    action::take, requireAuthority);
            // Rotate only after the ordinary visit returns. Keep the original pending
            // index if the authority/transport call throws before producing evidence.
            current.pending.removeFirst();
            current.unvisited--;
            if (receipt.isPresent()) {
                current.receipts[index] = receipt.orElseThrow();
            } else {
                current.pending.addLast(index);
            }
        }
        requireAuthority.run();
        // These receipts were observed alongside durable drain facts. They avoid
        // repeated journal reads within this one page but are not settlement proof.
        // The page authority independently verifies the exact receipts and ALL drains.
        return current.pending.isEmpty() ? Optional.of(List.of(current.receipts)) : Optional.empty();
    }

    private static final class PageProgress {
        private final CompactionPageAuthority.Issued issued;
        private final CompactionStage.Receipt[] receipts;
        private final ArrayDeque<Integer> pending = new ArrayDeque<>();
        private int unvisited;

        PageProgress(CompactionPageAuthority.Issued issued) {
            this.issued = issued;
            receipts = new CompactionStage.Receipt[issued.attempts().size()];
            unvisited = receipts.length;
            for (int i = 0; i < receipts.length; i++) {
                pending.addLast(i);
            }
        }
    }

    private static final class VisitBudget {
        private int remaining;

        VisitBudget(int limit) {
            remaining = limit;
        }

        boolean take() {
            if (remaining == 0) return false;
            remaining--;
            return true;
        }
    }

    /** Invoked only for a group without original journal issuance, within the action budget. */
    @FunctionalInterface
    public interface AdmissionSelector {
        Optional<WorkerCompactionStageDispatcher.Admission> select(CompactionStageCodec.Work work);
    }
}
