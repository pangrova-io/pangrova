package org.pangrova.coordinator.maintenance;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.pangrova.coordinator.maintenance.enums.PublishOutcome;

/**
 * Cross-authority directory transactional publish and recovery.
 *
 * <p>When a directory operation spans multiple authorities (catalogs, schemas,
 * or storage namespaces), each authority must atomically observe the change.
 * This publisher writes a durable transaction record before touching any
 * authority, applies to each authority in order, and marks the transaction
 * committed only after all authorities succeed. A crash between phases leaves
 * a pending transaction whose recovery replays or rolls back idempotently.</p>
 *
 * <p>Recovery scans pending transactions older than the stall timeout and
 * either completes or aborts them based on per-authority outcome probes.</p>
 */
public final class DirectoryTransactionPublisher {

    private static final Logger LOG = LoggerFactory.getLogger(DirectoryTransactionPublisher.class);

    private final DirectoryTransactionStore store;
    private final Duration stallTimeout;

    /**
     * Creates a publisher over a durable transaction store.
     *
     * @param store       durable transaction persistence
     * @param stallTimeout minimum age before a pending transaction is eligible for recovery
     */
    public DirectoryTransactionPublisher(DirectoryTransactionStore store, Duration stallTimeout) {
        this.store = Objects.requireNonNull(store, "store");
        if (stallTimeout == null || stallTimeout.isNegative() || stallTimeout.isZero()) {
            throw new IllegalArgumentException("stallTimeout must be positive");
        }
        this.stallTimeout = stallTimeout;
    }

    /**
     * Publishes a directory operation across multiple authorities atomically.
     *
     * <p>Phase 1: write a PENDING transaction record.
     * Phase 2: apply to each authority in order.
     * Phase 3: mark COMMITTED after all succeed, or ABORTED on first failure.</p>
     *
     * @param operation  the directory operation to publish
     * @param authorities ordered list of authority targets
     * @return publish outcome
     */

    /**
     * Result of a single publish attempt.
     *
     * @param transactionId durable transaction identifier
     * @param outcome       final outcome
     * @param committed     authorities that applied successfully
     * @param failed        authorities that failed (empty when COMMITTED)
     */
    public record PublishResult(String transactionId, PublishOutcome outcome,
            List<String> committed, List<String> failed) {
        public PublishResult {
            Objects.requireNonNull(transactionId, "transactionId");
            Objects.requireNonNull(outcome, "outcome");
            committed = List.copyOf(committed);
            failed = List.copyOf(failed);
        }
    }

    /** Publishes the directory operation to the selected authorities and records its outcome. */
    public PublishResult publish(DirectoryOperation operation, List<String> authorities) {
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(authorities, "authorities");
        if (authorities.isEmpty()) {
            throw new IllegalArgumentException("authorities must not be empty");
        }
        String transactionId = UUID.randomUUID().toString();
        Instant now = Instant.now();
        DirectoryTransactionRecord record = DirectoryTransactionRecord.pending(
                transactionId, operation, authorities, now);
        store.writeTransaction(record);
        LOG.info("event=directory_transaction_started transactionId={} authorities={}",
                transactionId, authorities.size());

        List<String> committed = new ArrayList<>();
        List<String> failed = new ArrayList<>();
        for (String authority : authorities) {
            try {
                store.applyToAuthority(authority, operation);
                committed.add(authority);
            } catch (RuntimeException failure) {
                failed.add(authority);
                LOG.warn("event=directory_authority_failed transactionId={} authority={} error={}",
                        transactionId, authority, failure.getMessage(), failure);
                break;
            }
        }

        if (failed.isEmpty()) {
            store.markCommitted(transactionId, Instant.now());
            LOG.info("event=directory_transaction_committed transactionId={}", transactionId);
            return new PublishResult(transactionId, PublishOutcome.COMMITTED, committed, failed);
        }
        store.markAborted(transactionId, Instant.now());
        LOG.warn("event=directory_transaction_aborted transactionId={} committed={} failed={}",
                transactionId, committed.size(), failed.size());
        return new PublishResult(transactionId, PublishOutcome.ABORTED, committed, failed);
    }

    /**
     * Recovers pending transactions that have stalled past the timeout.
     *
     * <p>For each stalled transaction, probes each uncommitted authority to
     * determine whether the apply succeeded before the crash. If all
     * authorities report applied, marks COMMITTED; otherwise retries or
     * aborts based on the operation's idempotency contract.</p>
     *
     * @return number of transactions recovered
     */
    public int recoverStalled() {
        Instant cutoff = Instant.now().minus(stallTimeout);
        List<DirectoryTransactionRecord> stalled = store.loadPendingBefore(cutoff);
        if (stalled.isEmpty()) {
            return 0;
        }
        int recovered = 0;
        for (DirectoryTransactionRecord record : stalled) {
            try {
                recovered += recoverOne(record) ? 1 : 0;
            } catch (RuntimeException failure) {
                LOG.warn("event=directory_transaction_recovery_failed transactionId={} error={}",
                        record.transactionId(), failure.getMessage(), failure);
            }
        }
        if (recovered > 0) {
            LOG.info("event=directory_transaction_recovery_completed recovered={}", recovered);
        }
        return recovered;
    }

    private boolean recoverOne(DirectoryTransactionRecord record) {
        List<String> uncommitted = store.probeUncommittedAuthorities(
                record.transactionId(), record.authorities());
        if (uncommitted.isEmpty()) {
            store.markCommitted(record.transactionId(), Instant.now());
            LOG.info("event=directory_transaction_recovered_committed transactionId={}",
                    record.transactionId());
            return true;
        }
        if (record.operation().idempotent()) {
            for (String authority : uncommitted) {
                try {
                    store.applyToAuthority(authority, record.operation());
                } catch (RuntimeException failure) {
                    LOG.warn("event=directory_transaction_recovery_retry transactionId={} authority={}",
                            record.transactionId(), authority, failure);
                    return false;
                }
            }
            store.markCommitted(record.transactionId(), Instant.now());
            return true;
        }
        store.markAborted(record.transactionId(), Instant.now());
        LOG.warn("event=directory_transaction_recovery_aborted transactionId={}",
                record.transactionId());
        return true;
    }

}
