package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.server.coordinator.bootstrap.enums.ReadContinuationOutcome;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal;
import org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal.DrainReceipt;
import org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal.IssuedAttempt;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.runtime.QueryManager.OrdinaryQueryRetry;
import org.pangrova.server.coordinator.bootstrap.lifecycle.CoordinatorCallbackLifetime;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.pangrova.server.coordinator.bootstrap.enums.CompactionVisit;
import org.pangrova.server.coordinator.bootstrap.enums.CdcVisit;

/** Collects compact Worker exit evidence independently of logical query replay. */
final class RecoveredTaskDrainPoll implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(RecoveredTaskDrainPoll.class);
    private static final long CALLBACK_DRAIN_TIMEOUT_MS = 5_000;
    // Bound network fan-out independently of the shared cleanup executor.
    static final int MAX_IN_FLIGHT_PAGES = 4;
    private static final long ORDINARY_RETRY_WINDOW_NANOS = TimeUnit.SECONDS.toNanos(5);

    /** Separate format-owned terminal decision, never a generic SQL retirement inference. */
    interface CompactionRecovery {
        /** Resolves the original format owner and decision together; OTHER leaves normal SQL recovery in charge. */
        CompactionVisit visit(ExecutionAnchor claim);
        void defer(ExecutionAnchor claim);
    }

    private volatile java.util.function.Function<ExecutionAnchor, CdcVisit> cdcRecovery;
    private volatile CompactionRecovery compactionRecovery;

    synchronized void installCdcRecovery(java.util.function.Function<ExecutionAnchor, CdcVisit> recovery) {
        if (closed || scheduler != null || cdcRecovery != null) {
            throw new IllegalStateException("CDC recovery must be installed before the HA drain owner starts");
        }
        cdcRecovery = java.util.Objects.requireNonNull(recovery);
    }

    synchronized void installCompactionRecovery(CompactionRecovery recovery) {
        if (closed || scheduler != null || compactionRecovery != null) {
            throw new IllegalStateException("Compaction recovery must be installed before the HA drain owner starts");
        }
        compactionRecovery = java.util.Objects.requireNonNull(recovery);
    }

    /** The callback must own the original query's atomic decision, not merely observe completed drains. */
    interface OrdinaryReadContinuation {
        ReadContinuationOutcome visit(ExecutionAnchor claim, OrdinaryQueryRetry retry);

        /** Non-authorizing eligibility for a short, bounded wait; cold recovery is still the fallback. */
        default boolean mayAwaitRetry(ExecutionAnchor claim) { return false; }
    }

    private volatile OrdinaryReadContinuation ordinaryContinuation;
    private final Map<String, ScopedRetry> ordinaryRetries = new HashMap<>();

    synchronized void installOrdinaryContinuation(OrdinaryReadContinuation recovery) {
        if (closed || scheduler != null || ordinaryContinuation != null) {
            throw new IllegalStateException("Ordinary retry recovery must be assembled before the drain owner starts");
        }
        ordinaryContinuation = java.util.Objects.requireNonNull(recovery);
    }

    /** Publish a newly adopted claim together with its authenticated retry, before the first page can start. */
    synchronized boolean offerOrdinaryRetry(ExecutionAnchor claim, OrdinaryQueryRetry request) {
        if (closed || ordinaryContinuation == null || !claim.executionId().equals(request.original().receipt().queryId())
                || !claim.expiresAt().isAfter(java.time.Instant.now())) return false;
        track(List.of(claim));
        var selected = candidates.get(claim.executionId());
        if (selected == null) selected = inFlight.get(claim.executionId());
        if (selected == null || !new ScopedRetry(claim, request).matches(selected.claim())) return false;
        return offerOrdinaryRetry(request);
    }

    /** Binds a fresh authenticated request to the exact local claim already being reconciled. */
    synchronized boolean offerOrdinaryRetry(OrdinaryQueryRetry request) {
        if (closed || ordinaryContinuation == null) return false;
        var queryId = request.original().receipt().queryId();
        var scan = candidates.get(queryId);
        if (scan == null) scan = inFlight.get(queryId);
        if (scan == null || !scan.claim().expiresAt().isAfter(java.time.Instant.now())) return false;
        var current = ordinaryRetries.get(queryId);
        if (current != null && !current.matches(scan.claim())) return false;
        ordinaryRetries.put(queryId, new ScopedRetry(scan.claim(), request));
        return true;
    }

    private final RecoveredTaskDrainJournal journal;
    private final Function<TaskStateEvent, CompletableFuture<SchedulerCancelResult>> seal;
    private final java.util.function.Predicate<ExecutionAnchor> retire;
    private final Executor executor;
    private final long retryNanos;
    private final java.util.function.Consumer<org.pangrova.protocol.v2.TaskReport> recoveredDrainObserver;
    private final CoordinatorCallbackLifetime callbacks = new CoordinatorCallbackLifetime();
    private final LinkedHashMap<String, Scan> candidates = new LinkedHashMap<>();
    private final Map<String, Scan> inFlight = new HashMap<>();
    private ScheduledExecutorService scheduler;
    private ScheduledFuture<?> scheduled;
    private long scheduledAt;
    private long generation;
    private boolean closed;

    RecoveredTaskDrainPoll(RecoveredTaskDrainJournal journal,
            Function<TaskStateEvent, CompletableFuture<SchedulerCancelResult>> seal,
            java.util.function.Predicate<ExecutionAnchor> retire, Executor executor, long retryMillis) {
        this(journal, seal, retire, executor, retryMillis, ignored -> { });
    }

    RecoveredTaskDrainPoll(RecoveredTaskDrainJournal journal,
            Function<TaskStateEvent, CompletableFuture<SchedulerCancelResult>> seal,
            java.util.function.Predicate<ExecutionAnchor> retire, Executor executor, long retryMillis,
            java.util.function.Consumer<org.pangrova.protocol.v2.TaskReport> recoveredDrainObserver) {
        this.recoveredDrainObserver = java.util.Objects.requireNonNull(recoveredDrainObserver);
        this.journal = journal;
        this.seal = seal;
        this.retire = retire;
        this.executor = executor;
        retryNanos = TimeUnit.MILLISECONDS.toNanos(retryMillis);
    }

    synchronized void start(ScheduledExecutorService schedulerOwner) {
        if (closed || this.scheduler != null) throw new IllegalStateException("Task drain recovery cannot start");
        this.scheduler = schedulerOwner;
        scheduleNext();
    }

    synchronized void track(List<ExecutionAnchor> claims) {
        if (closed) return;
        for (var claim : claims) {
            String executionId = claim.executionId();
            if (!supersedes(claim, inFlight.get(executionId))) continue;
            candidates.compute(executionId, (id, current) -> {
                if (!supersedes(claim, current)) return current;
                var retry = ordinaryRetries.get(id);
                if (retry != null && !retry.matches(claim)) ordinaryRetries.remove(id, retry);
                return new Scan(claim, 0, false, System.nanoTime(), 0);
            });
        }
        scheduleNext();
    }

    private static boolean supersedes(ExecutionAnchor claim, Scan previous) {
        return previous == null || claim.fencingToken() > previous.claim().fencingToken();
    }

    private void scheduleNext() {
        if (closed || scheduler == null || inFlight.size() >= MAX_IN_FLIGHT_PAGES) return;
        long now = System.nanoTime();
        long delay = candidates.values().stream()
                .filter(candidate -> !inFlight.containsKey(candidate.claim().executionId()))
                .mapToLong(candidate -> Math.max(0, candidate.readyAtNanos() - now))
                .min().orElse(-1);
        if (delay < 0) return;
        if (scheduled != null) {
            if (scheduledAt - now <= delay) return;
            scheduled.cancel(false);
        }
        scheduledAt = now + delay;
        long ticket = ++generation;
        try {
            scheduled = scheduler.schedule(() -> submit(ticket), delay, TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException rejected) {
            scheduled = null;
            LOG.warn("event=recovered_task_drain_schedule_rejected error={}", rejected.getMessage());
        }
    }

    private void submit(long ticket) {
        Scan scan;
        CoordinatorCallbackLifetime.Operation operation;
        synchronized (this) {
            if (closed || ticket != generation) return;
            scheduled = null;
            long now = System.nanoTime();
            var ready = candidates.values().iterator();
            do {
                if (!ready.hasNext()) {
                    scheduleNext();
                    return;
                }
                scan = ready.next();
            } while (inFlight.containsKey(scan.claim().executionId()) || now - scan.readyAtNanos() < 0);
            operation = callbacks.enter();
            ready.remove();
            inFlight.put(scan.claim().executionId(), scan);
            scheduleNext();
        }
        Scan next = scan;
        try {
            executor.execute(() -> operation.run(() -> startPage(next)));
        } catch (RejectedExecutionException rejected) {
            operation.close();
            complete(next, next.delayed(retryNanos));
        }
    }

    private void startPage(Scan current) {
        boolean submitted = false;
        CoordinatorCallbackLifetime.Operation continuation = null;
        try {
            var cdc = cdcRecovery;
            if (cdc != null) {
                switch (cdc.apply(current.claim())) {
                    case RETIRED, DEFERRED -> {
                        submitted = true;
                        complete(current, null);
                        return;
                    }
                    case RETRY -> {
                        submitted = true;
                        complete(current, current.delayed(retryNanos));
                        return;
                    }
                    case OTHER -> { }
                    default -> throw new IllegalStateException("Unknown CDC recovery disposition");
                }
            }
            var compaction = compactionRecovery;
            if (compaction != null) {
                switch (compaction.visit(current.claim())) {
                    case RETIRED, DEFERRED -> {
                        submitted = true;
                        complete(current, null);
                        return;
                    }
                    case RETRY -> {
                        submitted = true;
                        complete(current, current.delayed(retryNanos));
                        return;
                    }
                    case OTHER, COLLECT_DRAINS -> { }
                    default -> throw new IllegalStateException("Unknown compaction recovery disposition");
                }
            }
            var page = journal.pendingTaskDrains(current.claim(), current.afterRowId());
            if (page.isEmpty()) {
                submitted = true;
                finishPage(current, page, List.of());
                return;
            }
            synchronized (this) {
                if (closed) return;
                continuation = callbacks.enter();
            }
            var replies = page.stream().map(attempt -> requestDrain(attempt.event())).toList();
            var responseOwner = continuation;
            CompletableFuture.allOf(replies.toArray(CompletableFuture<?>[]::new))
                    .whenComplete((ignored, failure) -> resumePage(current, page, replies, responseOwner));
            submitted = true;
        } catch (RuntimeException failure) {
            logScanFailure(current, failure);
        } finally {
            if (!submitted) {
                if (continuation != null) continuation.close();
                complete(current, current.delayed(retryNanos));
            }
        }
    }

    private void resumePage(Scan current, List<IssuedAttempt> page,
            List<CompletableFuture<SchedulerCancelResult>> replies, CoordinatorCallbackLifetime.Operation operation) {
        try {
            executor.execute(() -> operation.run(() -> finishPage(current, page, replies)));
        } catch (RejectedExecutionException rejected) {
            operation.close();
            complete(current, current.delayed(retryNanos));
        }
    }

    private void finishPage(Scan current, List<IssuedAttempt> page,
            List<CompletableFuture<SchedulerCancelResult>> replies) {
        Scan next = current.delayed(retryNanos);
        try {
            next = reconcile(current, page, replies);
        } catch (RuntimeException failure) {
            logScanFailure(current, failure);
        } finally {
            complete(current, next);
        }
    }

    private static void logScanFailure(Scan current, RuntimeException failure) {
        LOG.warn("event=recovered_task_drain_scan_failed queryId={} error={}",
                current.claim().executionId(), failure.getMessage(), failure);
    }

    private Scan reconcile(Scan current, List<IssuedAttempt> page,
            List<CompletableFuture<SchedulerCancelResult>> replies) {
        List<DrainReceipt> receipts = new ArrayList<>(replies.size());
        for (int index = 0; index < replies.size(); index++) {
            // The aggregate continuation starts only after every reply has settled.
            var result = replies.get(index).join();
            var attempt = page.get(index);
            if (result.isSuccess()) {
                // Recovery's transport validates the original admission seal. Required
                // observers must persist this exact proof before the journal retires it.
                try {
                    var proof = result.executionDrainReceipt();
                    recoveredDrainObserver.accept(proof);
                    receipts.add(new DrainReceipt(attempt.rowId(), proof.toByteArray()));
                } catch (RuntimeException | LinkageError failure) {
                    // This proof is not retained, but the other exact Worker receipts are still valid.
                    LOG.debug("event=recovered_task_drain_observer_pending queryId={} taskId={}",
                            attempt.event().queryId(), attempt.event().taskId(), failure);
                }
            } else {
                LOG.debug("event=recovered_task_drain_pending queryId={} taskId={} status={} reason={}",
                        attempt.event().queryId(), attempt.event().taskId(), result.status(), result.errorMessage());
            }
        }
        if (!receipts.isEmpty() && !journal.retainTaskDrains(current.claim(), receipts)) return null;
        boolean unresolved = current.unresolved() || receipts.size() < page.size();
        if (page.size() == RecoveredTaskDrainJournal.PAGE_SIZE) {
            return new Scan(current.claim(), page.get(page.size() - 1).rowId(), unresolved,
                    System.nanoTime(), current.retryWaitUntil());
        }
        if (unresolved) return retrySweep(current);
        var retry = exactRetry(current.claim());
        if (retry != null) {
            var result = java.util.Objects.requireNonNull(ordinaryContinuation.visit(current.claim(), retry));
            if (result == ReadContinuationOutcome.STARTED) return null;
            if (result == ReadContinuationOutcome.TEMPORARILY_UNAVAILABLE) return retrySweep(current);
            clearRetry(current.claim());
        } else {
            var waiting = awaitOrdinaryRetry(current);
            if (waiting != null) return waiting;
            // Recheck a retry offered while consulting the non-authorizing journal probe.
            retry = exactRetry(current.claim());
            if (retry != null && current.retryWaitUntil() == 0) return retrySweep(current);
        }
        return switch (journal.confirmRecoveredTaskDrains(current.claim())) {
            case PENDING_RECEIPTS -> retrySweep(current);
            case CONFIRMED -> retire.test(current.claim()) ? null : retrySweep(current);
            case MISSING_ISSUANCE -> {
                LOG.warn("event=recovered_task_drain_incomplete_issuance queryId={}", current.claim().executionId());
                yield null;
            }
            case PENDING_COORDINATOR_STATEMENT -> {
                LOG.info("event=recovered_statement_exit_unproven queryId={}", current.claim().executionId());
                yield null;
            }
            case NO_SQL_EVIDENCE -> finishCompactionDrain(current);
            case LOST_CLAIM, PENDING_WRITE -> null;
        };
    }

    private Scan awaitOrdinaryRetry(Scan current) {
        var runtime = ordinaryContinuation;
        if (runtime == null || !current.claim().expiresAt().isAfter(java.time.Instant.now())) return null;
        long now = System.nanoTime();
        long deadline = current.retryWaitUntil();
        if (deadline == 0) {
            if (!runtime.mayAwaitRetry(current.claim())) return null;
            deadline = now + ORDINARY_RETRY_WINDOW_NANOS;
        }
        if (now - deadline >= 0) return null;
        return new Scan(current.claim(), 0, false, now + Math.min(retryNanos, deadline - now), deadline);
    }

    private synchronized OrdinaryQueryRetry exactRetry(ExecutionAnchor claim) {
        var retry = ordinaryRetries.get(claim.executionId());
        return retry != null && retry.matches(claim) ? retry.request() : null;
    }

    private synchronized void clearRetry(ExecutionAnchor claim) {
        var retry = ordinaryRetries.get(claim.executionId());
        if (retry != null && retry.matches(claim)) ordinaryRetries.remove(claim.executionId(), retry);
    }

    private record ScopedRetry(ExecutionAnchor claim, OrdinaryQueryRetry request) {
        boolean matches(ExecutionAnchor other) {
            return claim.executionId().equals(other.executionId()) && claim.ownerId().equals(other.ownerId())
                    && claim.ownerIncarnation().equals(other.ownerIncarnation())
                    && claim.fencingToken() == other.fencingToken();
        }
    }

    private Scan finishCompactionDrain(Scan current) {
        var compaction = compactionRecovery;
        if (compaction == null) return null;
        return switch (compaction.visit(current.claim())) {
            case RETIRED, DEFERRED, OTHER -> null;
            case RETRY -> retrySweep(current);
            case COLLECT_DRAINS -> {
                // An incomplete original remains pending; yield rather than keeping an
                // idle recovered anchor alive with no eligible publication decision.
                compaction.defer(current.claim());
                yield null;
            }
        };
    }

    private Scan retrySweep(Scan current) {
        return new Scan(current.claim(), 0, false, System.nanoTime() + retryNanos, current.retryWaitUntil());
    }

    /** One unavailable attempt must not discard the receipts or callback lifetime of its peers. */
    private CompletableFuture<SchedulerCancelResult> requestDrain(TaskStateEvent event) {
        try {
            return seal.apply(event).handle((result, failure) -> {
                if (failure != null) {
                    return SchedulerCancelResult.failed(failure.toString(), true);
                }
                return result != null ? result : SchedulerCancelResult.failed("Missing drain result", true);
            });
        } catch (RuntimeException | LinkageError failure) {
            return CompletableFuture.completedFuture(SchedulerCancelResult.failed(failure.toString(), true));
        }
    }

    private synchronized void complete(Scan current, Scan next) {
        String executionId = current.claim().executionId();
        if (!inFlight.remove(executionId, current)) return;
        if (next == null) clearRetry(current.claim());
        if (!closed && next != null) candidates.putIfAbsent(executionId, next);
        scheduleNext();
    }

    @Override
    public void close() {
        synchronized (this) {
            closed = true;
            candidates.clear();
            ordinaryRetries.clear();
            if (scheduled != null) scheduled.cancel(false);
        }
        callbacks.close(CALLBACK_DRAIN_TIMEOUT_MS);
    }

    private record Scan(ExecutionAnchor claim, long afterRowId, boolean unresolved, long readyAtNanos,
            long retryWaitUntil) {
        Scan delayed(long delayNanos) {
            return new Scan(claim, afterRowId, unresolved, System.nanoTime() + delayNanos, retryWaitUntil);
        }
    }
}
