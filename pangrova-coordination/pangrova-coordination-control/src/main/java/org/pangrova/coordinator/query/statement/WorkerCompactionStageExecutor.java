package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.coordinator.maintenance.CompactionPageExecution;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BooleanSupplier;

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
    private long lastPage = -1;
    private int nextActionOffset;

    /** Binds the caller-owned run context and bounded visit policy to the existing dispatcher. */
    public WorkerCompactionStageExecutor(WorkerCompactionStageDispatcher dispatcher,
            CatalogExecutionBinding catalog, String schema, String table, ExecutionAnchor anchor,
            AdmissionSelector selector, int maxActionsPerVisit) {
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
    }

    void requireRun(CompactionPlan plan) {
        if (!plan.run().runId().toString().equals(anchor.executionId())) {
            throw new IllegalArgumentException("Compaction plan differs from its actual execution anchor");
        }
    }

    @Override
    public Optional<List<CompactionStage.Receipt>> stageOrReplayAvailable(
            CompactionPageAuthority.Issued issued, Runnable requireAuthority) {
        return forVisit().stageOrReplayAvailable(issued, requireAuthority);
    }

    /** One budget spans every page in the caller's scheduler quantum. */
    CompactionPageExecution.DeferredStageExecutor forVisit() {
        var budget = new VisitBudget(maxActionsPerVisit);
        return (issued, requireAuthority) -> stagePage(issued, requireAuthority, budget);
    }

    private synchronized Optional<List<CompactionStage.Receipt>> stagePage(
            CompactionPageAuthority.Issued issued, Runnable requireAuthority, VisitBudget budget) {
        requireRun(issued.page().cursor().plan());
        requireAuthority.run();
        int allowance = Math.min(budget.remaining, issued.attempts().size());
        BooleanSupplier permit = budget::take;
        long pageOrdinal = issued.page().cursor().ordinal();
        int count = issued.attempts().size();
        if (count == 0) return Optional.of(List.of());
        if (lastPage != pageOrdinal) {
            lastPage = pageOrdinal;
            nextActionOffset = 0;
        }
        var receipts = new CompactionStage.Receipt[count];
        int filled = 0;
        for (int i = 0; i < count; i++) {
            int index = (nextActionOffset + i) % count;
            var attempt = issued.attempts().get(index);
            var work = new CompactionStageCodec.Work(catalog, schema, table, pageOrdinal, attempt);
            var receipt = dispatcher.advanceOwned(work, anchor,
                    () -> permit.getAsBoolean() ? selector.select(work) : Optional.empty(),
                    permit, requireAuthority);
            if (receipt.isPresent()) {
                receipts[index] = receipt.orElseThrow();
                filled++;
            }
        }
        // A permanently unavailable early group must not monopolize every bounded visit.
        // Only action order rotates; the output retains the original canonical group order.
        nextActionOffset = (nextActionOffset + allowance) % count;
        requireAuthority.run();
        return filled == count ? Optional.of(List.of(receipts)) : Optional.empty();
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
