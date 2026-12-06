package org.pangrova.coordinator.maintenance;

import java.time.Instant;
import java.util.List;

/**
 * Durable persistence SPI for cross-authority directory transactions.
 *
 * <p>Implementations must provide atomic write of the transaction record and
 * idempotent authority-level apply probes. The store is the single source of
 * truth for transaction state transitions.</p>
 */
public interface DirectoryTransactionStore {

    /**
     * Writes a new PENDING transaction record.
     *
     * @param record the transaction to persist
     */
    void writeTransaction(DirectoryTransactionRecord record);

    /**
     * Applies the operation to a specific authority.
     *
     * @param authority target authority identifier
     * @param operation the directory operation to apply
     * @throws RuntimeException if the authority cannot apply the operation
     */
    void applyToAuthority(String authority, DirectoryOperation operation);

    /**
     * Marks a transaction as COMMITTED after all authorities succeed.
     *
     * @param transactionId transaction to commit
     * @param committedAt   instant of commitment
     */
    void markCommitted(String transactionId, Instant committedAt);

    /**
     * Marks a transaction as ABORTED after an authority failure.
     *
     * @param transactionId transaction to abort
     * @param abortedAt     instant of abort
     */
    void markAborted(String transactionId, Instant abortedAt);

    /**
     * Loads all PENDING transactions created before the cutoff.
     *
     * @param cutoff only transactions older than this instant are returned
     * @return list of stalled pending transactions
     */
    List<DirectoryTransactionRecord> loadPendingBefore(Instant cutoff);

    /**
     * Probes which authorities have not yet applied the operation.
     *
     * @param transactionId transaction to probe
     * @param authorities   full authority list from the transaction record
     * @return authorities that have not yet applied successfully
     */
    List<String> probeUncommittedAuthorities(String transactionId, List<String> authorities);
}
