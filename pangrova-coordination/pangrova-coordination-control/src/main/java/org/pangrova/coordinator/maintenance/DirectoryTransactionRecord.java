package org.pangrova.coordinator.maintenance;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import org.pangrova.coordinator.maintenance.enums.TransactionState;

/**
 * Durable record of a cross-authority directory transaction.
 *
 * @param transactionId unique transaction identifier
 * @param operation     the directory operation being published
 * @param authorities   ordered list of authority targets
 * @param createdAt     instant the transaction was created
 * @param state         current transaction state
 * @param resolvedAt    instant the transaction was committed or aborted (nullable)
 */
public record DirectoryTransactionRecord(String transactionId, DirectoryOperation operation,
        List<String> authorities, Instant createdAt, TransactionState state, Instant resolvedAt) {

    public DirectoryTransactionRecord {
        Objects.requireNonNull(transactionId, "transactionId");
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(authorities, "authorities");
        Objects.requireNonNull(createdAt, "createdAt");
        Objects.requireNonNull(state, "state");
        authorities = List.copyOf(authorities);
    }

    /** Creates a PENDING transaction record. */
    public static DirectoryTransactionRecord pending(String transactionId,
            DirectoryOperation operation, List<String> authorities, Instant createdAt) {
        return new DirectoryTransactionRecord(transactionId, operation, authorities,
                createdAt, TransactionState.PENDING, null);
    }

    /** Transaction lifecycle states. */
}
