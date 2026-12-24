package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadIdentity;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ClosingReadCursor;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadLease;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;

import java.time.Clock;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/**
 * Fair bounded local close observation followed by independent durable recovery.
 * Cancellation requests and observed state are not physical drain evidence.
 */
final class TrainingDatasetReadReconciler {
    private static final int MAX_RECOVERED_READS_PER_POLL = 32;
    private static final long LOCAL_BUDGET_NANOS = TimeUnit.MILLISECONDS.toNanos(250);

    private final int localLimit;
    private final long localBudgetNanos;
    private final LongSupplier nanoTime;
    private final AtomicBoolean polling = new AtomicBoolean();
    private String after;
    private String sweepEnd;
    private Optional<ClosingReadCursor> closingAfter = Optional.empty();

    TrainingDatasetReadReconciler() {
        this(TrainingDatasetLifecycleStore.MAX_READ_LOOKUPS, LOCAL_BUDGET_NANOS, System::nanoTime);
    }

    TrainingDatasetReadReconciler(int localLimit, long localBudgetNanos, LongSupplier nanoTime) {
        if (localLimit <= 0 || localLimit > TrainingDatasetLifecycleStore.MAX_READ_LOOKUPS
                || localBudgetNanos <= 0) {
            throw new IllegalArgumentException("Invalid Dataset local read reconciliation budget");
        }
        this.localLimit = localLimit;
        this.localBudgetNanos = localBudgetNanos;
        this.nanoTime = Objects.requireNonNull(nanoTime);
    }

    /**
     * Remove only the exact observed entry, never a replacement. At most one poll
     * owns the continuation; a failed entry cannot strand all later readers.
     */
    <T> void poll(ConcurrentNavigableMap<String, T> localReads, Function<T, ReadRequest> requestOf,
            TrainingDatasetLifecycleStore lifecycle, Predicate<String> queryRetired,
            Consumer<String> cancelRead, Consumer<ReadLease> closeRead, Clock clock) {
        if (!polling.compareAndSet(false, true)) return;
        try {
            RuntimeException localFailure;
            try {
                localFailure = reconcilePage(localReads, requestOf, lifecycle, queryRetired,
                        cancelRead, closeRead, clock);
            } catch (RuntimeException failure) {
                localFailure = failure;
            }
            var attempted = new HashSet<ReadIdentity>();
            RuntimeException expiryFailure = requestExpired(localReads, lifecycle, cancelRead, clock, attempted);
            localFailure = combine(localFailure, expiryFailure);
            localFailure = combine(localFailure, replayClosing(localReads, lifecycle, cancelRead, attempted));
            try {
                // Durable recovery is independent of local progress and local errors.
                lifecycle.reconcileRetiredSnapshotReads(MAX_RECOVERED_READS_PER_POLL, clock.instant());
            } catch (RuntimeException failure) {
                localFailure = combine(localFailure, failure);
            }
            if (localFailure != null) throw localFailure;
        } finally {
            polling.set(false);
        }
    }

    private static RuntimeException requestExpired(ConcurrentNavigableMap<String, ?> localReads,
            TrainingDatasetLifecycleStore lifecycle, Consumer<String> cancelRead, Clock clock,
            Set<ReadIdentity> attempted) {
        try {
            return cancelUntracked(localReads, cancelRead, attempted,
                    lifecycle.requestExpiredDataReads(MAX_RECOVERED_READS_PER_POLL, clock.instant()));
        } catch (RuntimeException storage) {
            return storage;
        }
    }

    /** Observe durable intents independently of new expiry work, even after a restart or lost response. */
    private RuntimeException replayClosing(ConcurrentNavigableMap<String, ?> localReads,
            TrainingDatasetLifecycleStore lifecycle, Consumer<String> cancelRead, Set<ReadIdentity> attempted) {
        try {
            var page = lifecycle.closingDataReads(closingAfter, MAX_RECOVERED_READS_PER_POLL);
            // A failed ordinary cancellation must not strand later keys; wrap at the finite upper key.
            closingAfter = page.next();
            return cancelUntracked(localReads, cancelRead, attempted, page.identities());
        } catch (RuntimeException storage) {
            return storage;
        }
    }

    private static RuntimeException cancelUntracked(ConcurrentNavigableMap<String, ?> localReads,
            Consumer<String> cancelRead, Set<ReadIdentity> attempted, List<ReadIdentity> identities) {
        RuntimeException failure = null;
        for (var identity : identities) {
            // Locally tracked readers retain their existing fair local sweep. Cancellation requests
            // never prove physical drain, and an untracked duplicate hint is simply idempotent.
            if (localReads.containsKey(identity.readId()) || !attempted.add(identity)) continue;
            try {
                cancelRead.accept(identity.readId());
            } catch (RuntimeException cancellation) {
                failure = combine(failure, cancellation);
            }
        }
        return failure;
    }

    private static RuntimeException combine(RuntimeException first, RuntimeException next) {
        if (first == null) return next;
        if (next != null && first != next) first.addSuppressed(next);
        return first;
    }

    private <T> RuntimeException reconcilePage(ConcurrentNavigableMap<String, T> localReads,
            Function<T, ReadRequest> requestOf, TrainingDatasetLifecycleStore lifecycle,
            Predicate<String> queryRetired, Consumer<String> cancelRead, Consumer<ReadLease> closeRead, Clock clock) {
        var page = nextPage(localReads, requestOf);
        if (page.isEmpty()) return null;
        long started = nanoTime.getAsLong();
        var identities = page.stream().map(entry -> ReadIdentity.of(entry.request())).toList();
        // One database snapshot of at most localLimit keys. On batch failure the
        // same bounded page is isolated per read; an independent read can still progress.
        Optional<Map<ReadIdentity, ReadLease>> observed;
        try {
            observed = Optional.of(Map.copyOf(lifecycle.findReads(identities)));
        } catch (RuntimeException failure) {
            observed = Optional.empty();
        }
        RuntimeException localFailure = null;
        int attempted = 0;
        for (var entry : page) {
            if (attempted > 0 && nanoTime.getAsLong() - started >= localBudgetNanos) break;
            attempted++;
            after = entry.key();
            var request = entry.request();
            try {
                Optional<ReadLease> lease = observed.isPresent()
                        ? Optional.ofNullable(observed.orElseThrow().get(ReadIdentity.of(request)))
                        : lifecycle.findRead(request.key().id().tenantId(), request.readId());
                if (reconcileLocal(request, lease, lifecycle, queryRetired, cancelRead, closeRead, clock)) {
                    localReads.remove(entry.key(), entry.owner());
                }
            } catch (RuntimeException failure) {
                var contextual = new IllegalStateException(
                        "Training Dataset read close reconciliation failed: " + entry.key(), failure);
                if (localFailure == null) localFailure = contextual;
                else localFailure.addSuppressed(contextual);
            }
        }
        return localFailure;
    }

    private record LocalRead<T>(String key, T owner, ReadRequest request) { }

    private <T> List<LocalRead<T>> nextPage(ConcurrentNavigableMap<String, T> reads,
            Function<T, ReadRequest> requestOf) {
        var remaining = after == null ? reads : reads.subMap(after, false, sweepEnd, true);
        if (after == null || remaining.isEmpty()) {
            after = null;
            var last = reads.lastEntry();
            if (last == null) {
                sweepEnd = null;
                return List.of();
            }
            // Freeze the sweep's upper key. Continuously arriving larger keys
            // cannot indefinitely delay revisiting the older live readers.
            sweepEnd = last.getKey();
            remaining = reads.headMap(sweepEnd, true);
        }
        var page = new ArrayList<LocalRead<T>>(localLimit);
        for (var entry : remaining.entrySet()) {
            if (page.size() == localLimit) break;
            T owner = entry.getValue();
            page.add(new LocalRead<>(entry.getKey(), owner, requestOf.apply(owner)));
        }
        // Do not wrap within a pass: a small live cohort is visited only once.
        return List.copyOf(page);
    }

    /** True means the local registration may be forgotten; no new durable drain authority is created. */
    private static boolean reconcileLocal(ReadRequest request, Optional<ReadLease> lease,
            TrainingDatasetLifecycleStore lifecycle, Predicate<String> queryRetired,
            Consumer<String> cancelRead, Consumer<ReadLease> closeRead, Clock clock) {
        if (lease.isPresent() && !lease.orElseThrow().request().equals(request)) {
            throw new IllegalStateException("Observed Dataset read differs from its exact local owner");
        }
        if (request.strategy() == TrainingDatasetReadStrategy.SNAPSHOT && queryRetired.test(request.readId())) {
            return lease.isEmpty() || lifecycle.reconcileSnapshotRead(request, clock.instant());
        }
        if (lease.isPresent() && lease.orElseThrow().state() == TrainingDatasetReadState.DRAINED) {
            return true;
        }
        if (lease.isPresent() && lease.orElseThrow().state() == TrainingDatasetReadState.CLOSING) {
            closeRead.accept(lease.orElseThrow());
        } else {
            var now = clock.instant();
            if (!request.expiresAt().isAfter(now)) {
                cancelRead.accept(request.readId());
            } else if (lease.isPresent() && lease.orElseThrow().state() == TrainingDatasetReadState.ACTIVE) {
                lifecycle.requestCloseIfAuthorizationRevoked(request, now).ifPresent(closeRead);
            }
        }
        return false;
    }
}
