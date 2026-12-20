package org.pangrova.persistence.query.api.commit;

import org.pangrova.connector.api.commit.NativeWriteFinalization;
import org.pangrova.persistence.query.api.enums.WriteCommitState;

import org.pangrova.common.api.annotation.Stable;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.pangrova.common.file.CopyFilePublication;

/**
 * Write-ahead journal for distributed write commits.
 *
 * <p>Ensures idempotent commit behavior across coordinator crash/recovery cycles.
 * Before calling {@code ConnectorMetadata.finishDistributedWrite()}, the coordinator
 * records a PENDING intent. After the commit succeeds, it marks the entry COMMITTED.
 * On recovery, already-COMMITTED entries are skipped.</p>
 *
 * <p>Implementations must guarantee that {@link #recordIntent(WriteCommitEntry)} is
 * durable before returning, so that a crash between intent-record and commit-execute
 * leaves a recoverable PENDING entry.</p>
 */
@Stable(since = "1.0")
public interface WriteCommitJournal extends WriteCommitOutbox {

    /**
     * Records a commit intent synchronously (blocks until persisted).
     * Must be called BEFORE {@code finishDistributedWrite()}.
     *
     * @param entry the commit intent with state {@link WriteCommitState#PENDING}
     * @return PENDING when the exact redo is available, or COMMITTED when the exact
     *         terminal receipt already exists, including after redo retirement
     * @throws JournalWriteException if persistence fails or admission conflicts
     */
    WriteCommitState recordIntent(WriteCommitEntry entry);

    /**
     * Durably records a confirmed external manifest before catalog visibility is changed.
     * The fingerprint must match an existing intent; repeated identical publication
     * succeeds and different version/digest evidence is rejected.
     */
    void recordPublication(String queryId, String commitFingerprint, NativeWriteFinalization publication);

    /**
     * Durably records a COPY file's marker-verified Iceberg publication before marking
     * the write COMMITTED or retiring its redo intent. In-memory journals must reject COPY.
     */
    void recordCopyFilePublication(WriteCommitEntry entry, CopyFilePublication publication);

    /** Returns exact durable COPY evidence, including its snapshot ID; conflicting evidence fails closed. */
    Optional<CopyFilePublication> findCopyFilePublication(WriteCommitEntry entry);

    /** Whether an exact durable consumer requires confirmed publication before retiring this intent. */
    boolean requiresPublication(WriteCommitEntry intent);

    /**
     * Marks an unanchored intent as COMMITTED after successful commit.
     * Must be called AFTER {@code finishDistributedWrite()} succeeds.
     *
     * @param queryId the query identifier of the committed write
     * @throws JournalWriteException if the update fails
     */
    void markCommitted(String queryId);

    /**
     * Persists the proven outcome of an exact intent under its current execution fence.
     * A recovery owner supplies its own token, not the token that admitted the intent.
     * The durable implementation locks the authority and records the outcome in one statement.
     *
     * @return false when the execution token is no longer current
     * @throws IllegalStateException if the journal identity or outcome conflicts
     */
    boolean recordTerminalOutcome(WriteCommitEntry intent, long fencingToken, WriteCommitState outcome);

    /** Binds the actual current token to the format's one-time external publication gate. */
    default org.pangrova.connector.api.commit.DistributedWriteCommitContext publicationContext(
            WriteCommitEntry entry, long currentToken) {
        return entry.commitContext(() -> tryBeginPublication(entry, currentToken));
    }

    /**
     * Binds the current fenced owner to the original resumable realtime event intent.
     * Only the format's exact independently observed missing event keys may be appended on replay.
     */
    default org.pangrova.connector.api.commit.DistributedWriteCommitContext realtimeEventPublicationContext(
            WriteCommitEntry entry, long currentToken) {
        return entry.commitContext(() -> claimRealtimeEventPublication(entry, currentToken));
    }

    /** Durable stores may renew the same pending event publication without adding another intent or authority. */
    default boolean claimRealtimeEventPublication(WriteCommitEntry intent, long fencingToken) {
        throw new UnsupportedOperationException(
                "Realtime event publication requires the durable current owner journal");
    }

    /** Returns true only to the caller that durably wins first publication of the exact pending intent. */
    boolean tryBeginPublication(WriteCommitEntry intent, long fencingToken);

    /** Installs an irrevocable abort barrier only when the external publication gate is still unopened. */
    boolean abortBeforePublication(WriteCommitEntry intent, long fencingToken);

    /**
     * Checks whether a write for the given query has already been committed.
     * Used during recovery to skip already-committed writes (idempotency guard).
     * The compact terminal receipt remains available after redo retirement.
     *
     * @param queryId the query identifier to check
     * @return true if a COMMITTED terminal receipt exists for this queryId
     */
    boolean isCommitted(String queryId);

    /**
     * Retrieves the commit entry for a given query, if one exists.
     *
     * @param queryId the query identifier
     * @return the entry, or empty if no entry exists
     */
    Optional<WriteCommitEntry> getEntry(String queryId);

    /** Retained terminal identity, independent of whether the replayable redo still exists. */
    Optional<WriteCommitReceipt> getReceipt(String queryId);

    /**
     * Finds a batch awaiting publication or the most recently confirmed checkpoint for
     * one exact CDC source generation. An unresolved batch takes priority over confirmed
     * history so another batch cannot bypass it after leadership transfer. The checkpoint
     * retains known source ranges after redo retirement. A legacy receipt with no ranges
     * provides no checkpoint. Fenced replay of a pending intent reads the redo separately.
     */
    Optional<CdcWriteCheckpoint> findCdcCheckpoint(String tenantId, String streamId, String sourceEpoch);

    /**
     * Resolves the last committed source for readers in this exact tenant and stream incarnation.
     * Pending work never grants visibility or hides the prior committed batch. This lookup cannot
     * be used to admit writes, which must first reconcile any pending checkpoint.
     */
    Optional<CdcWriteCheckpoint> findCommittedCdcCheckpoint(String tenantId, String streamId, String sourceEpoch);

    /**
     * Latest committed event-bearing receipt and its trailing control-only receipts in commit order.
     * Verify the whole suffix before disclosing its first batch. This never selects an ACK position.
     */
    List<CdcWriteCheckpoint> committedCdcEventHead(String tenantId, String streamId, String sourceEpoch);

    /**
     * One event-bearing batch and its published base in the same journal snapshot.
     * All trailing controls are mandatory authorization inputs. No field represents
     * a cumulative row count across batches, a broker ACK, or a physical index.
     */
    record CdcEventProgress(List<CdcWriteCheckpoint> checkpoints, long sourceVersion, long committedRows,
            long committedStages, long committedBytes, long baseVersion, long baseRowCount) {
        public CdcEventProgress {
            checkpoints = List.copyOf(checkpoints);
            if (checkpoints.isEmpty() || checkpoints.size() > MAX_CDC_HISTORY_BATCHES
                    || checkpoints.stream().anyMatch(checkpoint -> checkpoint.state() != WriteCommitState.COMMITTED)
                    || checkpoints.stream().skip(1).anyMatch(checkpoint -> !checkpoint.provenEmptyEvents())
                    || committedStages <= 0 || committedRows < committedStages || committedBytes <= 0
                    || sourceVersion < 2 || sourceVersion > baseVersion || baseVersion > 3
                    || (baseVersion == 2 ? baseRowCount != 0 : baseRowCount <= 0)
                    || sourceVersion != baseVersion && (committedStages != 1 || committedRows != baseRowCount)) {
                throw new IllegalArgumentException("Invalid committed event head progress");
            }
            long decoded = checkpoints.get(0).cdcSource().eventTimeEvidence().orElseThrow().ranges().stream()
                    .mapToLong(range -> range.decodedEnvelopes()).reduce(0L, Math::addExact);
            if (committedRows != decoded) {
                throw new IllegalArgumentException("Event progress differs from the original committed envelopes");
            }
        }
    }

    /** Joint snapshot of the committed head and its exact active base, only for a sealed event publication. */
    Optional<CdcEventProgress> committedCdcEventProgress(String tenantId, String streamId, String sourceEpoch);

    /** Maximum number of complete receipts in one immutable history range. Never truncate at this bound. */
    int MAX_CDC_HISTORY_BATCHES = 64;

    /**
     * A closed interval in durable commit order, within one tenant and one stream generation.
     * An absent lower bound starts at the first committed receipt. Unknown, pending or reversed
     * endpoints yield no interval. Never infer the order from offsets or timestamps.
     */
    List<CdcWriteCheckpoint> committedCdcRange(String tenantId, String streamId, String sourceEpoch,
            Optional<String> firstExecutionId, String lastExecutionId);

    /**
     * Replays PENDING entries only for executions atomically claimed by the
     * recovering process.
     * Returns entries that were recorded but not yet marked COMMITTED,
     * indicating writes that may need retry or cleanup.
     *
     * @return list of PENDING entries, ordered by timestamp ascending
     */
    List<WriteCommitEntry> replayPendingEntries(Set<String> executionIds);

    /**
     * Persists a terminal barrier after a confirmed abort of an unanchored intent.
     * Query failure or a timeout alone is not evidence that a catalog commit was aborted.
     * Repeating the same ABORTED transition is idempotent. Missing, different, committed,
     * or externally published intents are rejected; the immutable identity is never deleted.
     *
     * @param queryId execution identifier without a durable anchor
     * @param commitFingerprint immutable fingerprint of the reconciled intent
     * @throws IllegalStateException if the intent is missing, differs or has publication evidence
     * @throws JournalWriteException if persistence fails
     */
    void markAborted(String queryId, String commitFingerprint);

    /**
     * Purges only an acknowledged committed entry with no outstanding deferred work.
     * Pending intents are retained for reconciliation, including after query failure.
     *
     * @param queryId the query identifier to purge
     */
    void purge(String queryId);
}
