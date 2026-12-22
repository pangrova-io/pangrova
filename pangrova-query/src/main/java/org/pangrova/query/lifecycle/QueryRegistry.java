package org.pangrova.query.lifecycle;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.pangrova.query.exception.QueryRegistrationPendingException;
import org.pangrova.query.lifecycle.TenantAdmissionPort.LocalUsage;

/** Owns local query membership, including retained terminal states and outstanding physical cleanup. */
public final class QueryRegistry {
    /** Largest offset a bounded projection may retain candidates for. */
    public static final int MAX_PAGE_OFFSET = 10_000;

    private static final LocalUsage EMPTY_TENANT_USAGE = new LocalUsage(0, 0);
    private static final Comparator<Map.Entry<String, QueryStateMachine>> NEWEST_FIRST =
            Comparator.<Map.Entry<String, QueryStateMachine>, Instant>comparing(
                    entry -> entry.getValue().getCreatedAt())
                    .reversed()
                    .thenComparing(Map.Entry::getKey);

    /** Bounded, deterministically ordered projection of local query membership. */
    public record QueryPage(List<Map.Entry<String, QueryStateMachine>> entries, int totalMatches) {
        public QueryPage {
            entries = List.copyOf(entries);
        }
    }

    private final ConcurrentHashMap<String, LocalUsage> tenantUsage;
    private final ConcurrentHashMap<String, QueryStateMachine> queries = new ConcurrentHashMap<>();
    // Initializers may call external services. Reserve the identity outside shared map operations.
    private final ConcurrentHashMap<String, QueryStateMachine> registering = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, QueryStateMachine> pendingSubmissions = new ConcurrentHashMap<>();
    private final Object submissionGate = new Object();
    private final AtomicInteger outstanding = new AtomicInteger();
    private final ReentrantLock drainLock = new ReentrantLock();
    private final Condition progressed = drainLock.newCondition();

    public QueryRegistry() {
        this(false);
    }

    public QueryRegistry(boolean trackTenantUsage) {
        tenantUsage = trackTenantUsage ? new ConcurrentHashMap<>() : null;
    }

    /** Initializes a new lifetime before making it visible. A duplicate never invokes the initializer. */
    public QueryStateMachine register(String id, QueryStateMachine state, Runnable initialize) {
        return register(id, state, initialize, true);
    }

    /** A quality reader is drain-accounted independently while its parent owns the local usage count. */
    public QueryStateMachine registerQualityRead(String id, QueryStateMachine state) {
        return register(id, state, () -> { }, false);
    }

    private QueryStateMachine register(String id, QueryStateMachine state, Runnable initialize, boolean charge) {
        synchronized (submissionGate) {
            QueryStateMachine pending = pendingSubmissions.get(id);
            if (pending != null && pending != state) {
                throw new QueryRegistrationPendingException(id);
            }
            QueryStateMachine competing = registering.putIfAbsent(id, state);
            if (competing != null) return competing;
        }
        try {
            QueryStateMachine current = queries.get(id);
            if (current != null) return current;
            initialize.run();
            if (charge && tenantUsage != null) {
                state.bindTenantUsage(this);
            }
            outstanding.incrementAndGet();
            queries.put(id, state);
            return null;
        } finally {
            registering.remove(id, state);
        }
    }

    /** Atomically publishes a drain-accounted candidate before admission can block. */
    public boolean reserveSubmission(String id, QueryStateMachine state) {
        synchronized (submissionGate) {
            if (queries.containsKey(id) || registering.containsKey(id)) return false;
            return pendingSubmissions.putIfAbsent(id, state) == null;
        }
    }

    /** Returns the exact candidate that has not yet entered the executable registry. */
    public QueryStateMachine pendingSubmission(String id) {
        return pendingSubmissions.get(id);
    }

    /** Releases only the exact candidate reservation after registration or definitive cleanup. */
    public void releaseSubmission(String id, QueryStateMachine state) {
        if (pendingSubmissions.remove(id, state)) signalDrained();
    }

    /** Completes local bookkeeping and publishes global drain only with committed retirement evidence. */
    public void complete(String id, QueryStateMachine state, boolean retired) {
        if (!state.claimPhysicalCleanup(retired)) return;
        if (state.discardUnadmittedQuery()) queries.remove(id, state);
        if (outstanding.decrementAndGet() == 0) {
            signalDrained();
        }
    }

    private void signalDrained() {
        if (outstanding.get() == 0 && pendingSubmissions.isEmpty()) {
            drainLock.lock();
            try {
                progressed.signalAll();
            } finally {
                drainLock.unlock();
            }
        }
    }

    public QueryStateMachine get(String id) {
        return queries.get(id);
    }

    public Map<String, QueryStateMachine> snapshot() {
        return Map.copyOf(queries);
    }

    /**
     * Returns at most {@code limit} matching entries after {@code offset}, newest first with the
     * query id as tie-break so repeated calls page the same order. Only {@code offset + limit}
     * candidates are retained, so this projection never scales its residency with registry size.
     */
    public QueryPage page(Predicate<QueryStateMachine> filter, int offset, int limit) {
        if (offset < 0 || offset > MAX_PAGE_OFFSET) {
            throw new IllegalArgumentException("Query page offset must be within 0.." + MAX_PAGE_OFFSET);
        }
        if (limit < 1) {
            throw new IllegalArgumentException("Query page limit must be positive");
        }
        int capacity = offset + limit;
        var retained = new PriorityQueue<Map.Entry<String, QueryStateMachine>>(capacity, NEWEST_FIRST.reversed());
        int total = 0;
        for (var entry : queries.entrySet()) {
            if (!filter.test(entry.getValue())) {
                continue;
            }
            total++;
            var candidate = Map.entry(entry.getKey(), entry.getValue());
            if (retained.size() < capacity) {
                retained.add(candidate);
            } else if (NEWEST_FIRST.compare(candidate, retained.peek()) < 0) {
                retained.poll();
                retained.add(candidate);
            }
        }
        var ordered = new ArrayList<>(retained);
        ordered.sort(NEWEST_FIRST);
        int from = Math.min(offset, ordered.size());
        int to = Math.min(from + limit, ordered.size());
        return new QueryPage(ordered.subList(from, to), total);
    }

    /** Returns the current local occupancy directly by tenant. */
    public LocalUsage tenantUsage(String tenantId) {
        return tenantUsage == null ? EMPTY_TENANT_USAGE : tenantUsage.getOrDefault(tenantId, EMPTY_TENANT_USAGE);
    }

    // Called while holding the affected query's state lock. The map operation must not acquire state locks.
    void updateTenantUsage(String tenantId, int concurrentDelta, int queuedDelta) {
        tenantUsage.compute(tenantId, (id, existing) -> {
            var previous = existing == null ? EMPTY_TENANT_USAGE : existing;
            int concurrent = previous.concurrentQueries() + concurrentDelta;
            int queued = previous.queuedQueries() + queuedDelta;
            if (queued < 0 || queued > concurrent) {
                throw new IllegalStateException("Inconsistent query occupancy for tenant " + id);
            }
            return concurrent == 0 ? null : new LocalUsage(concurrent, queued);
        });
    }

    public void forEach(BiConsumer<String, QueryStateMachine> consumer) {
        queries.forEach(consumer);
    }

    public Set<String> outstandingIds() {
        return queries.entrySet().stream().filter(entry -> !entry.getValue().physicalCleanupApplied())
                .map(Map.Entry::getKey).collect(Collectors.toUnmodifiableSet());
    }

    public int outstandingCount() {
        return outstanding.get() + pendingSubmissions.size();
    }

    /** Admission is sealed by the caller. Pending cleanup is retried without holding the wait lock. */
    public boolean awaitDrain(long timeoutMillis, Runnable retryPending) {
        long started = System.nanoTime();
        long budget = TimeUnit.MILLISECONDS.toNanos(Math.max(0, timeoutMillis));
        while (outstanding.get() > 0 || !pendingSubmissions.isEmpty()) {
            retryPending.run();
            drainLock.lock();
            try {
                if (outstanding.get() == 0 && pendingSubmissions.isEmpty()) return true;
                long remaining = budget - (System.nanoTime() - started);
                if (remaining <= 0) return false;
                progressed.awaitNanos(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(100)));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return false;
            } finally {
                drainLock.unlock();
            }
        }
        return true;
    }

    /** Removes only the observed lifetime, after both terminal effects and physical release. */
    public int evictBefore(Instant cutoff, Predicate<String> pending) {
        int removed = 0;
        for (var entry : queries.entrySet()) {
            var state = entry.getValue();
            if (state.isTerminal() && state.terminalEffectsApplied() && state.physicalCleanupApplied()
                    && state.getCreatedAt().isBefore(cutoff) && !pending.test(entry.getKey())
                    && queries.remove(entry.getKey(), state)) {
                removed++;
            }
        }
        return removed;
    }
}
