package org.pangrova.coordinator.maintenance;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for cross-authority directory transactional publish and recovery.
 */
class DirectoryTransactionPublisherTest {

    private InMemoryTransactionStore store;
    private DirectoryTransactionPublisher publisher;

    @BeforeEach
    void setUp() {
        store = new InMemoryTransactionStore();
        publisher = new DirectoryTransactionPublisher(store, Duration.ofMinutes(5));
    }

    @Test
    void publishCommittedWhenAllAuthoritiesSucceed() {
        var operation = DirectoryOperation.idempotent("CREATE", "/data/test");
        var authorities = List.of("authority-a", "authority-b", "authority-c");

        var result = publisher.publish(operation, authorities);

        assertEquals(DirectoryTransactionPublisher.PublishOutcome.COMMITTED, result.outcome());
        assertEquals(3, result.committed().size());
        assertTrue(result.failed().isEmpty());
        assertEquals(DirectoryTransactionRecord.TransactionState.COMMITTED,
                store.state(result.transactionId()));
    }

    @Test
    void publishAbortedOnAuthorityFailure() {
        store.failAuthority("authority-b");
        var operation = DirectoryOperation.idempotent("DROP", "/data/test");
        var authorities = List.of("authority-a", "authority-b", "authority-c");

        var result = publisher.publish(operation, authorities);

        assertEquals(DirectoryTransactionPublisher.PublishOutcome.ABORTED, result.outcome());
        assertEquals(1, result.committed().size());
        assertEquals("authority-a", result.committed().get(0));
        assertEquals(1, result.failed().size());
        assertEquals("authority-b", result.failed().get(0));
        assertEquals(DirectoryTransactionRecord.TransactionState.ABORTED,
                store.state(result.transactionId()));
    }

    @Test
    void publishRequiresNonEmptyAuthorities() {
        var operation = DirectoryOperation.idempotent("CREATE", "/data/test");
        assertThrows(IllegalArgumentException.class, () ->
                publisher.publish(operation, List.of()));
    }

    @Test
    void recoverStalledCompletesIdempotentTransaction() {
        var operation = DirectoryOperation.idempotent("CREATE", "/data/test");
        var authorities = List.of("authority-a", "authority-b");

        // Simulate a crash after authority-a applied but before commit
        store.failAuthority("authority-b");
        var result = publisher.publish(operation, authorities);
        assertEquals(DirectoryTransactionPublisher.PublishOutcome.ABORTED, result.outcome());

        // Clear the failure and re-publish to get a pending transaction
        store.clearFailures();
        store.resetToPending(result.transactionId());

        int recovered = publisher.recoverStalled();
        assertEquals(1, recovered);
        assertEquals(DirectoryTransactionRecord.TransactionState.COMMITTED,
                store.state(result.transactionId()));
    }

    @Test
    void recoverStalledAbortsNonIdempotentTransaction() {
        var operation = DirectoryOperation.nonIdempotent("MIGRATE", "/data/test");
        var authorities = List.of("authority-a", "authority-b");

        store.failAuthority("authority-b");
        var result = publisher.publish(operation, authorities);
        store.resetToPending(result.transactionId());

        int recovered = publisher.recoverStalled();
        assertEquals(1, recovered);
        assertEquals(DirectoryTransactionRecord.TransactionState.ABORTED,
                store.state(result.transactionId()));
    }

    @Test
    void recoverStalledSkipsRecentTransactions() {
        var operation = DirectoryOperation.idempotent("CREATE", "/data/test");
        var authorities = List.of("authority-a");

        // Publish a recent transaction
        publisher.publish(operation, authorities);

        // No stalled transactions yet
        int recovered = publisher.recoverStalled();
        assertEquals(0, recovered);
    }

    @Test
    void recoverStalledHandlesEmptyStore() {
        int recovered = publisher.recoverStalled();
        assertEquals(0, recovered);
    }

    @Test
    void stallTimeoutMustBePositive() {
        assertThrows(IllegalArgumentException.class, () ->
                new DirectoryTransactionPublisher(store, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () ->
                new DirectoryTransactionPublisher(store, Duration.ofSeconds(-1)));
    }

    @Test
    void directoryOperationValidatesInputs() {
        assertThrows(NullPointerException.class, () ->
                new DirectoryOperation(null, "/path", Map.of(), true));
        assertThrows(IllegalArgumentException.class, () ->
                new DirectoryOperation("", "/path", Map.of(), true));
        assertThrows(IllegalArgumentException.class, () ->
                new DirectoryOperation("TYPE", "", Map.of(), true));
    }

    @Test
    void directoryOperationFactories() {
        var idempotent = DirectoryOperation.idempotent("CREATE", "/path");
        assertTrue(idempotent.idempotent());
        assertTrue(idempotent.parameters().isEmpty());

        var withParams = DirectoryOperation.idempotent("CREATE", "/path",
                Map.of("key", "value"));
        assertEquals("value", withParams.parameters().get("key"));

        var nonIdempotent = DirectoryOperation.nonIdempotent("MIGRATE", "/path");
        assertFalse(nonIdempotent.idempotent());
    }

    // In-memory test store

    private static class InMemoryTransactionStore implements DirectoryTransactionStore {
        private final Map<String, DirectoryTransactionRecord> transactions = new ConcurrentHashMap<>();
        private final Set<String> failedAuthorities = ConcurrentHashMap.newKeySet();
        private final Set<String> appliedAuthorities = ConcurrentHashMap.newKeySet();

        void failAuthority(String authority) {
            failedAuthorities.add(authority);
        }

        void clearFailures() {
            failedAuthorities.clear();
        }

        void resetToPending(String transactionId) {
            var record = transactions.get(transactionId);
            if (record != null) {
                transactions.put(transactionId, new DirectoryTransactionRecord(
                        record.transactionId(), record.operation(), record.authorities(),
                        record.createdAt(), DirectoryTransactionRecord.TransactionState.PENDING, null));
            }
        }

        DirectoryTransactionRecord.TransactionState state(String transactionId) {
            var record = transactions.get(transactionId);
            return record == null ? null : record.state();
        }

        @Override
        public void writeTransaction(DirectoryTransactionRecord record) {
            transactions.put(record.transactionId(), record);
        }

        @Override
        public void applyToAuthority(String authority, DirectoryOperation operation) {
            if (failedAuthorities.contains(authority)) {
                throw new RuntimeException("Simulated authority failure: " + authority);
            }
            appliedAuthorities.add(authority);
        }

        @Override
        public void markCommitted(String transactionId, Instant committedAt) {
            var record = transactions.get(transactionId);
            if (record != null) {
                transactions.put(transactionId, new DirectoryTransactionRecord(
                        record.transactionId(), record.operation(), record.authorities(),
                        record.createdAt(), DirectoryTransactionRecord.TransactionState.COMMITTED, committedAt));
            }
        }

        @Override
        public void markAborted(String transactionId, Instant abortedAt) {
            var record = transactions.get(transactionId);
            if (record != null) {
                transactions.put(transactionId, new DirectoryTransactionRecord(
                        record.transactionId(), record.operation(), record.authorities(),
                        record.createdAt(), DirectoryTransactionRecord.TransactionState.ABORTED, abortedAt));
            }
        }

        @Override
        public List<DirectoryTransactionRecord> loadPendingBefore(Instant cutoff) {
            return transactions.values().stream()
                    .filter(r -> r.state() == DirectoryTransactionRecord.TransactionState.PENDING)
                    .filter(r -> r.createdAt().isBefore(cutoff))
                    .toList();
        }

        @Override
        public List<String> probeUncommittedAuthorities(String transactionId, List<String> authorities) {
            // In this test store, all authorities are uncommitted unless explicitly applied
            return authorities.stream()
                    .filter(a -> !appliedAuthorities.contains(a))
                    .toList();
        }
    }
}
