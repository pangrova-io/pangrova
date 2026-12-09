package org.pangrova.materialization.usecase;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.execution.api.identity.QueryId;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.port.Clock;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRepository;

/**
 * Leases reader visibility of published generations for the lifetime of a query.
 *
 * <p>A query leases every generation it plans to scan before execution starts
 * and releases all of them when it reaches terminal cleanup. Long-running
 * queries renew their lease periodically; a coordinator that dies stops
 * renewing, so its pins expire and garbage collection can proceed.</p>
 */
public final class ReaderPinLeases {

    private static final Duration DEFAULT_LEASE = Duration.ofMinutes(5);

    private final MaterializationRepository repository;
    private final java.util.function.Consumer<ReaderPin> acquirePin;
    private final Clock clock;
    private final Duration lease;
    private final Set<QueryId> leased = ConcurrentHashMap.newKeySet();

    public ReaderPinLeases(MaterializationRepository repository, Clock clock) {
        this(repository, clock, DEFAULT_LEASE);
    }

    /**
     * Creates a lease registry with an explicit lease duration.
     *
     * @param repository durable reader pin store
     * @param clock time source
     * @param lease pin lease duration
     */
    public ReaderPinLeases(MaterializationRepository repository, Clock clock, Duration lease) {
        this(repository, clock, lease, repository::pinReader);
    }

    /** Binds production SQL pin admission to its durable execution grant. */
    public static ReaderPinLeases forActiveQueries(MaterializationRepository repository, Clock clock) {
        return new ReaderPinLeases(repository, clock, DEFAULT_LEASE, repository::pinActiveQueryReader);
    }

    private ReaderPinLeases(MaterializationRepository repository, Clock clock, Duration lease,
            java.util.function.Consumer<ReaderPin> acquirePin) {
        this.acquirePin = acquirePin;
        this.repository = Objects.requireNonNull(repository, "repository");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (lease == null || lease.isZero() || lease.isNegative()) {
            throw new IllegalArgumentException("reader pin lease must be positive");
        }
        this.lease = lease;
    }

    /**
     * Leases a generation for a query.
     *
     * @param generation generation the query will scan
     * @param query owning query
     * @param owner query owner identity
     */
    public void acquire(GenerationId generation, QueryId query, String owner) {
        Instant now = clock.now();
        acquirePin.accept(new ReaderPin(generation, ReaderId.query(query), owner,
                now.plus(lease), now));
        leased.add(query);
    }

    /**
     * Releases every generation leased by a query.
     *
     * @param query owning query
     */
    public void release(QueryId query) {
        if (!leased.contains(query)) {
            return;
        }
        repository.releaseReaderPins(ReaderId.query(query));
        leased.remove(query);
    }

    /**
     * Renews every generation leased by a still-running query.
     *
     * @param queries owning queries
     */
    public void renew(Collection<QueryId> queries) {
        Instant now = clock.now();
        RuntimeException failure = null;
        Set<QueryId> batch = new LinkedHashSet<>();
        for (QueryId query : queries) {
            if (!leased.contains(query) || !batch.add(query)) continue;
            if (batch.size() == MaterializationRepository.MAX_QUERY_RENEWAL_BATCH) {
                failure = renewBatch(batch, now, failure);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) failure = renewBatch(batch, now, failure);
        if (failure != null) throw failure;
    }

    private RuntimeException renewBatch(Set<QueryId> batch, Instant now, RuntimeException failure) {
        try {
            repository.renewQueryReaderPins(
                    batch.stream().map(ReaderId::query).toList(), now.plus(lease), now);
        } catch (RuntimeException renewalFailure) {
            // Continue other bounded batches; the existing periodic tick retries failed leases.
            if (failure == null) return renewalFailure;
            failure.addSuppressed(renewalFailure);
        }
        return failure;
    }

    /**
     * Deletes one bounded batch of expired query pins; refresh attempts require explicit release.
     *
     * @return number of deleted pins
     */
    public int purgeExpired() {
        return repository.purgeExpiredReaderPins(clock.now(), GcPolicy.EXPIRED_QUERY_PIN_BATCH_SIZE);
    }

    /** Renewal period that keeps an active query well inside its lease. */
    public Duration renewInterval() {
        return lease.dividedBy(3);
    }

    /** Lease granted to each query. */
    public Duration lease() {
        return lease;
    }
}
