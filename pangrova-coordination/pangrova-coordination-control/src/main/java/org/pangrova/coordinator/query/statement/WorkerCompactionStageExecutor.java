package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.coordinator.maintenance.CompactionPageExecution;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import java.util.ArrayList;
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
        requireRun(issued.page().cursor().plan());
        requireAuthority.run();
        int[] remaining = {Math.min(maxActionsPerVisit, issued.attempts().size())};
        BooleanSupplier permit = () -> {
            if (remaining[0] == 0) return false;
            remaining[0]--;
            return true;
        };
        long pageOrdinal = issued.page().cursor().ordinal();
        var receipts = new ArrayList<CompactionStage.Receipt>(issued.attempts().size());
        for (var attempt : issued.attempts()) {
            var work = new CompactionStageCodec.Work(catalog, schema, table, pageOrdinal, attempt);
            var receipt = dispatcher.advanceOwned(work, anchor,
                    () -> permit.getAsBoolean() ? selector.select(work) : Optional.empty(),
                    permit, requireAuthority);
            receipt.ifPresent(receipts::add);
        }
        requireAuthority.run();
        // All ready from durable stage and drain evidence, or the whole exact page remains pending.
        return receipts.size() == issued.attempts().size() ? Optional.of(List.copyOf(receipts)) : Optional.empty();
    }

    /** Invoked only for a group without original journal issuance, within the action budget. */
    @FunctionalInterface
    public interface AdmissionSelector {
        Optional<WorkerCompactionStageDispatcher.Admission> select(CompactionStageCodec.Work work);
    }
}
