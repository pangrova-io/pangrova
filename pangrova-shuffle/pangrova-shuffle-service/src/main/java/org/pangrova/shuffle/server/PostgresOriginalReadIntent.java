package org.pangrova.shuffle.server;

import org.pangrova.protocol.catalog.OriginalResultReadIntent;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.shuffle.server.enums.ShuffleAllocationState;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;

/** Loads the original Coordinator's fenced, capability-free reservation; no scope state is changed. */
final class PostgresOriginalReadIntent {
    private static final String FIND = """
            SELECT q.original_result_read_intent,
                floor(extract(epoch FROM a.expires_at) * 1000)::bigint AS anchor_expiry,
                floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint AS now_ms
            FROM public.execution_anchor a
            JOIN public.query_state_journal q ON q.query_id = a.execution_id
            WHERE a.execution_id = ? AND a.owner_id = ? AND a.owner_incarnation = ? AND a.fencing_token = ?
                AND a.recovery_drain_state = 1 AND a.expires_at > clock_timestamp()
                AND q.state = 'QUEUED' AND q.original_result_read_intent IS NOT NULL
                AND NOT EXISTS (SELECT 1 FROM public.query_state_journal t WHERE t.query_id = q.query_id
                                AND t.state IN ('FINISHED', 'FAILED', 'CANCELLED'))
                AND NOT EXISTS (SELECT 1 FROM public.write_commit_journal w WHERE w.query_id = q.query_id)
            """;

    private PostgresOriginalReadIntent() { }

    /** Caller holds the live execution anchor and original Shuffle scope locks. */
    static long requireGrant(Connection connection, PostgresShuffleStore.QueryScope scope,
            ShuffleServiceModel.Allocation allocation, TaskAttemptId attempt, long expiry) throws SQLException {
        var owner = attempt.getExecutionOwner();
        if (!scope.owner().equals(allocation.owner()) || scope.owner().getFencingToken() >= owner.getFencingToken()
                || !allocation.identity().queryId().equals(attempt.getQueryOrJobId())
                || allocation.state() != ShuffleAllocationState.FINALIZED) {
            throw new SecurityException("Recovered read has no retained finalized original allocation");
        }
        PostgresShuffleStore.requireNoCleanupIntent(connection, attempt.getQueryOrJobId());
        try (var statement = connection.prepareStatement(FIND)) {
            statement.setString(1, attempt.getQueryOrJobId());
            statement.setString(2, owner.getOwnerId());
            statement.setString(3, owner.getOwnerIncarnation());
            statement.setLong(4, owner.getFencingToken());
            try (var row = statement.executeQuery()) {
                if (!row.next()) throw new SecurityException("Original result read intent was not reserved");
                var intent = OriginalResultReadIntent.decode(row.getBytes(1));
                long anchorExpiry = row.getLong("anchor_expiry");
                long now = row.getLong("now_ms");
                int partition = attempt.getPartitionId();
                if (row.next() || partition < 0 || partition >= intent.partitions().size()
                        || partition >= allocation.shape().partitionCount()) {
                    throw new SecurityException("Original result read has no exact partition intent");
                }
                return requireExactLifetime(scope, allocation, attempt,
                        Math.min(expiry, anchorExpiry), now, intent);
            }
        } catch (IOException malformed) {
            throw new SQLException("Invalid original result read reservation", malformed);
        }
    }

    /** Proves that the same reserved Worker was actually issued before any original bytes may be read. */
    static void requireIssued(Connection connection, TaskAttemptId attempt, long deadline) throws SQLException {
        var owner = attempt.getExecutionOwner();
        try (var statement = connection.prepareStatement("""
                SELECT admission_seal FROM public.task_state_journal
                WHERE query_id = ? AND task_id = ? AND stage_id = ? AND coordinator_id = ?
                  AND owner_incarnation = ? AND owner_fencing_token = ? AND state = 'SCHEDULED'
                  AND admission_seal IS NOT NULL AND recovery_drain_receipt IS NULL
                """)) {
            statement.setString(1, attempt.getQueryOrJobId());
            statement.setString(2, attempt.getTaskId());
            statement.setInt(3, attempt.getStageId());
            statement.setString(4, owner.getOwnerId());
            statement.setString(5, owner.getOwnerIncarnation());
            statement.setLong(6, owner.getFencingToken());
            try (var row = statement.executeQuery()) {
                if (!row.next()) throw new SecurityException("Recovered read task has not been durably issued");
                var seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.parseFrom(row.getBytes(1));
                org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.validate(seal, attempt.getTaskId());
                if (row.next() || !seal.getAttempt().equals(attempt) || seal.getDeadlineEpochMs() != deadline) {
                    throw new SecurityException("Recovered read differs from the exact issued Worker task");
                }
            }
        } catch (IOException malformed) {
            throw new SQLException("Invalid recovered Worker admission seal", malformed);
        }
    }

    private static long requireExactLifetime(PostgresShuffleStore.QueryScope scope,
            ShuffleServiceModel.Allocation allocation, TaskAttemptId attempt, long expiry, long now,
            OriginalResultReadIntent intent) {
        long deadline = intent.partitions().get(attempt.getPartitionId()).deadlineEpochMs();
        long retained = Math.min(scope.cleanupExpiresAtMs(), allocation.cleanupExpiresAtMs());
        if (deadline <= now || deadline > Math.min(expiry, retained)
                || !intent.covers(attempt, allocation.identity().shuffleId(), deadline)) {
            throw new SecurityException("Original read differs from the reserved Worker, allocation or deadline");
        }
        return deadline;
    }
}
