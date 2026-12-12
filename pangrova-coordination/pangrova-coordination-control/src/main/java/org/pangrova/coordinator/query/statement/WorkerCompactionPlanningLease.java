package org.pangrova.coordinator.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.runtime.lifecycle.ConnectorServiceLease;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.RecordedCompactionPlanningFactory;
import org.pangrova.protocol.maintenance.CompactionStageReadBudget;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Actual original admitted private service; the caller owns this artifact through its joined resource close. */
@Internal
public final class WorkerCompactionPlanningLease implements CompactionMaintenance, AutoCloseable {
    private final ConnectorServiceLease<?> service;
    private final RecordedCompactionPlanningFactory.Lease physical;
    private final CompactionPlanningRequest original;
    private final Optional<PublicationInvoker> publication;
    private final Optional<NoRewriteInvoker> noRewrite;
    private final Optional<CompactionStageReadBudget> stageReads;
    private int cursors;
    private int opening;
    private boolean retiring;
    private boolean closing;
    private boolean closed;

    private WorkerCompactionPlanningLease(ConnectorServiceLease<?> service,
            RecordedCompactionPlanningFactory.Lease physical, CompactionPlanningRequest original,
            Optional<PublicationInvoker> publication, Optional<NoRewriteInvoker> noRewrite,
            Optional<CompactionStageReadBudget> stageReads) {
        this.service = service;
        this.physical = physical;
        this.original = original;
        this.publication = Objects.requireNonNull(publication);
        this.noRewrite = Objects.requireNonNull(noRewrite);
        this.stageReads = Objects.requireNonNull(stageReads);
    }

    /** Original host-owned final publication; only the complete settlement, never a stage grant. */
    @FunctionalInterface
    public interface PublicationInvoker {
        Publication publish(CompactionPlan plan, SettlementSource settlements, Runnable requireOwned);
    }

    /** Original host-owned empty settlement; never a connector-local rewrite or synthetic publication. */
    @FunctionalInterface
    public interface NoRewriteInvoker {
        void complete(CompactionPlan plan, CompactionPlanPage emptyPage, Runnable requireOwned);
    }

    /** Only the already qualified host selects the actual service and supplies the original access. */
    public static <A, S extends RecordedCompactionPlanningFactory<A>> WorkerCompactionPlanningLease open(
            ConnectorServiceLease<S> service, CompactionPlanningRequest request, A originalAccess,
            Map<String, String> resolvedCatalog, Runnable requireOwned) {
        return open(service, request, originalAccess, resolvedCatalog, Optional.empty(), requireOwned);
    }

    /** Optional internal original publisher; it does not change the format's durable no-rewrite qualification. */
    public static <A, S extends RecordedCompactionPlanningFactory<A>> WorkerCompactionPlanningLease open(
            ConnectorServiceLease<S> service, CompactionPlanningRequest request, A originalAccess,
            Map<String, String> resolvedCatalog, Optional<PublicationInvoker> publication, Runnable requireOwned) {
        return open(service, request, originalAccess, resolvedCatalog, publication, Optional.empty(), requireOwned);
    }

    Optional<CompactionStageReadBudget> stageReads() { return stageReads; }

    /** Only the recorded source owner can supply the retained parent's exact original read requirement. */
    public static <A, S extends RecordedCompactionPlanningFactory<A>> WorkerCompactionPlanningLease open(
            ConnectorServiceLease<S> service, CompactionPlanningRequest request, A originalAccess,
            Map<String, String> resolvedCatalog, Optional<PublicationInvoker> publication,
            Optional<CompactionStageReadBudget> stageReads, Runnable requireOwned) {
        return open(service, request, originalAccess, resolvedCatalog, publication, Optional.empty(), stageReads,
                requireOwned);
    }

    /** The installed original host owner may settle its own exact empty plan. */
    public static <A, S extends RecordedCompactionPlanningFactory<A>> WorkerCompactionPlanningLease open(
            ConnectorServiceLease<S> service, CompactionPlanningRequest request, A originalAccess,
            Map<String, String> resolvedCatalog, Optional<PublicationInvoker> publication,
            Optional<NoRewriteInvoker> noRewrite, Optional<CompactionStageReadBudget> stageReads,
            Runnable requireOwned) {
        Objects.requireNonNull(service);
        try {
            Objects.requireNonNull(publication);
            Objects.requireNonNull(noRewrite);
            Objects.requireNonNull(stageReads);
            requireOwned.run();
            var checkpoint = ConnectorServiceLease.hostCallback(requireOwned);
            var physical = service.call(format -> Objects.requireNonNull(
                    format.open(request, originalAccess, resolvedCatalog, checkpoint)));
            return new WorkerCompactionPlanningLease(service, physical, request, publication, noRewrite, stageReads);
        } catch (RuntimeException | Error failure) {
            try {
                service.close();
            } catch (RuntimeException close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    @Override public CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity table,
            CompactionPlan.Budget budget, Runnable requireOwned) {
        if (!original.run().equals(run) || !original.table().equals(table) || !original.budget().equals(budget)) {
            throw new IllegalArgumentException("Private planning requires the exact original admitted maintenance run");
        }
        var checkpoint = ConnectorServiceLease.hostCallback(requireOwned);
        return service.call(ignored -> physical.plan(run, table, budget, checkpoint));
    }

    @Override public CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable requireOwned) {
        var checkpoint = ConnectorServiceLease.hostCallback(requireOwned);
        return service.call(ignored -> physical.nextPage(cursor, checkpoint));
    }

    @Override public Optional<PlanPageSource> planPages(CompactionPlan plan, Runnable requireOwned) {
        var checkpoint = ConnectorServiceLease.hostCallback(requireOwned);
        return service.call(ignored -> physical.planPages(plan, checkpoint)).map(source -> visitor -> {
            var host = ConnectorServiceLease.captureHostContext();
            service.call(ignored -> {
                source.visit(page -> host.run(() -> visitor.accept(page)));
                return null;
            });
        });
    }

    @Override public Optional<PlanPageCursor> openPlanCursor(CompactionPlan plan, Runnable requireOwned) {
        synchronized (this) {
            if (closing) throw new IllegalStateException("Original planning lease is closing");
            opening = Math.incrementExact(opening);
        }
        try {
            var checkpoint = ConnectorServiceLease.hostCallback(requireOwned);
            return service.call(ignored -> physical.openPlanCursor(plan, checkpoint)).map(cursor -> {
                synchronized (this) {
                    cursors = Math.incrementExact(cursors);
                }
                return new OwnedCursor(cursor);
            });
        } finally {
            synchronized (this) {
                opening--;
            }
        }
    }

    private final class OwnedCursor implements PlanPageCursor {
        private final PlanPageCursor cursor;
        private boolean retired;

        private OwnedCursor(PlanPageCursor cursor) { this.cursor = cursor; }
        @Override public synchronized CompactionPlanPage next(Runnable requireOwned) {
            if (retired) throw new IllegalStateException("Original plan cursor is closed");
            var checkpoint = ConnectorServiceLease.hostCallback(requireOwned);
            return service.call(ignored -> cursor.next(checkpoint));
        }
        @Override public synchronized void close() {
            if (retired) return;
            try {
                service.call(ignored -> {
                    cursor.close();
                    return null;
                });
            } finally {
                // Retirement is committed before the physical join: a plugin release failure must not
                // leave the owning lease waiting for a cursor that can never report itself joined.
                synchronized (WorkerCompactionPlanningLease.this) {
                    cursors--;
                    retired = true;
                }
            }
        }
    }

    @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
        var checkpoint = ConnectorServiceLease.hostCallback(requireActive);
        return service.call(ignored -> physical.stage(attempt, checkpoint));
    }

    @Override public boolean settlesDurableNoRewrite() {
        return noRewrite.isPresent() || service.call(ignored -> physical.settlesDurableNoRewrite());
    }

    @Override public void completeNoRewrite(CompactionPlan plan, CompactionPlanPage emptyPage, Runnable requireOwned) {
        if (noRewrite.isPresent()) {
            if (!original.run().equals(plan.run()) || !original.table().equals(plan.table())
                    || !original.budget().equals(plan.budget())
                    || !emptyPage.cursor().equals(CompactionPlanPage.Cursor.start(plan))
                    || !emptyPage.groups().isEmpty() || emptyPage.next().isPresent()) {
                throw new IllegalArgumentException("Empty compaction differs from its original recorded plan");
            }
            requireOwned.run();
            noRewrite.orElseThrow().complete(plan, emptyPage, requireOwned);
            return;
        }
        var checkpoint = ConnectorServiceLease.hostCallback(requireOwned);
        service.call(ignored -> {
            physical.completeNoRewrite(plan, emptyPage, checkpoint);
            return null;
        });
    }

    @Override public Publication publish(CompactionPlan plan, SettlementSource settlements, Runnable requireOwned) {
        var checkpoint = ConnectorServiceLease.hostCallback(requireOwned);
        var host = ConnectorServiceLease.captureHostContext();
        if (publication.isPresent()) {
            if (!original.run().equals(plan.run()) || !original.table().equals(plan.table())
                    || !original.budget().equals(plan.budget())) {
                throw new IllegalArgumentException("Private publication differs from its original maintenance run");
            }
            checkpoint.run();
            // Pin the planning artifact while the original host invokes its separately scoped final metadata owner.
            return service.call(ignored -> host.call(() ->
                    publication.orElseThrow().publish(plan, settlements, requireOwned)));
        }
        return service.call(ignored -> physical.publish(plan,
                visitor -> host.run(() -> settlements.visit(settled -> service.call(format -> {
                    visitor.accept(settled);
                    return null;
                }))), checkpoint));
    }

    @Override public void close() {
        int unjoined;
        synchronized (this) {
            if (closed) return;
            if (opening != 0 || retiring) {
                throw new IllegalStateException("Original planning lease has an entry in flight");
            }
            unjoined = cursors;
            closing = true;
            retiring = true;
        }
        try {
            // The plugin grant is retired even when the host abandoned a traversal. Refusing here would
            // strand the connector service, pin its classloader and make the run permanently unretirable.
            service.closeAfter(physical::close);
            synchronized (this) {
                closed = true;
            }
        } finally {
            synchronized (this) {
                retiring = false;
            }
        }
        if (unjoined != 0) {
            throw new IllegalStateException("Original metadata cursors were abandoned: " + unjoined);
        }
    }
}
