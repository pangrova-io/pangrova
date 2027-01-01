package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.statement.MaintenanceLeaseGuard;
import org.pangrova.metastore.client.IndexCommitWork;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** One paced, bounded page at a time; the process cursor is just a hint, never a source of work. */
final class MetaScalarReconcile implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(MetaScalarReconcile.class);
    private static final Duration BUDGET = Duration.ofSeconds(10), TERM = Duration.ofSeconds(30);
    private final Supplier<CoordinatorMetaRuntime> runtime;
    private final Supplier<DistributedLease> leases;
    private final MetaIndexDeclarations declarations;
    private final ScheduledExecutorService scheduler;
    private Optional<UUID> after = Optional.empty();

    MetaScalarReconcile(
            Supplier<CoordinatorMetaRuntime> runtime,
            Supplier<DistributedLease> leases,
            MetaIndexDeclarations declarations) {
        this.runtime = runtime;
        this.leases = leases;
        this.declarations = declarations;
        this.scheduler =
                Executors.newSingleThreadScheduledExecutor(
                        r -> {
                            Thread t = new Thread(r, "meta-scalar-commit-reconcile");
                            t.setDaemon(true);
                            return t;
                        });
        scheduler.scheduleWithFixedDelay(this::tick, 0, 2, TimeUnit.SECONDS);
    }

    private void tick() {
        try {
            var r = runtime.get();
            var through = MetaCallDeadline.absoluteAfter(BUDGET);
            var budget = MetaCallDeadline.start(through, BUDGET);
            r.requireConfirmedReady(budget);
            var page = r.tableMaintenance().indexCommits(after, 1, through, budget);
            for (var table : page.tables()) {
                if (Thread.currentThread().isInterrupted()) return;
                try {
                    process(r, table);
                } catch (InterruptedException stopped) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Exception denied) {
                    LOG.debug("event=meta_scalar_commit_deferred table={}", table.id(), denied);
                }
            }
            after = page.next();
        } catch (RuntimeException unavailable) {
            LOG.debug("event=meta_scalar_work_unavailable", unavailable);
        }
    }

    private void process(CoordinatorMetaRuntime r, IndexCommitWork.Table table) throws Exception {
        var through = MetaCallDeadline.absoluteAfter(BUDGET);
        var budget = MetaCallDeadline.start(through, BUDGET);
        var actor = new MetaIndexBuildClaims(r).select(through, budget);
        var authority = leases.get();
        if (authority == null) return;
        var attempt = UUID.randomUUID();
        String key = "table-maintenance:" + table.id(),
                owner = actor.enrollment().getIdentity().getCoordinatorId() + ":" + attempt;
        var term = authority.tryAcquire(key, owner, TERM);
        if (term.isEmpty()) return;
        var won = term.orElseThrow();
        try (var guard = new MaintenanceLeaseGuard(authority, won, TERM)) {
            for (var index : table.indices()) {
                if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
                try {
                    guard.requireHeld();
                    var end = MetaCallDeadline.absoluteAfter(BUDGET);
                    var call = MetaCallDeadline.start(end, BUDGET);
                    var query=actor.client().textCommitSelection(actor.enrollment(),table,index,attempt,won.epoch());
                    var text=r.tableMaintenance().textCommitHolder(table,index,query,end,call);
                    if(text.isPresent()){
                        var selected=text.orElseThrow();guard.requireHeld();var launch=declarations.planCommittedText(selected);
                        guard.requireHeld();var fresh=MetaCallDeadline.absoluteAfter(BUDGET);
                        if(!actor.client().launchCommittedText(actor.enrollment(),table,index,attempt,won.epoch(),selected,launch,
                                fresh,MetaCallDeadline.start(fresh,BUDGET)).accepted())throw new IllegalStateException("Original BM25 commit CAS not accepted");
                        continue;
                    }
                    var receipt =
                            actor.client()
                                    .reconcileCommit(
                                            actor.enrollment(),
                                            index.id(),
                                            index.generation(),
                                            attempt,
                                            won.epoch(),
                                            table.revision(),
                                            table.proposal(),
                                            end,
                                            call);
                    var locator =
                            r.tableMaintenance()
                                    .indexCommitHolder(table, index, receipt, end, call);
                    if (locator.isEmpty()) continue;
                    guard.requireHeld();
                    var submitted = declarations.submitCommitted(locator.orElseThrow());
                    if (submitted.isPresent()) {
                        var construction = submitted.orElseThrow();
                        try {
                            var outcome = construction.get();
                            if (!outcome.isFullySuccessful()) {
                                throw new IllegalStateException("Scalar generation incomplete: " + outcome);
                            }
                        } catch (InterruptedException stop) {
                            construction.cancel(true);
                            throw stop;
                        }
                    }
                    guard.requireHeld();
                } catch (InterruptedException stop) {
                    throw stop;
                } catch (Exception refused) {
                    LOG.debug(
                            "event=meta_scalar_generation_deferred table={} index={}",
                            table.id(),
                            index.id(),
                            refused);
                }
            }
        } finally {
            authority.release(key, owner, won.epoch());
        }
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}
