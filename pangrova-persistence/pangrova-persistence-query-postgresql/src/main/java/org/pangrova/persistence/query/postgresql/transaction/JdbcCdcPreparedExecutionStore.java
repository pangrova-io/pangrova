package org.pangrova.persistence.query.postgresql.transaction;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.jdbc.operation.JdbcExecutionIdentityLock;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;
import org.pangrova.persistence.query.api.commit.CdcPreparedExecution;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/** Retains the exact successful CDC Worker cohort under the original live publication authority. */
public final class JdbcCdcPreparedExecutionStore {
    private final DataSource dataSource;

    public JdbcCdcPreparedExecutionStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    /** Atomically retains every original joined task or none; no connector side effect is authorized here. */
    public void record(CdcPreparedExecution prepared) {
        Objects.requireNonNull(prepared, "prepared");
        var intent = prepared.intent();
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                JdbcExecutionIdentityLock.lock(connection, intent.queryId());
                requireOriginalIntent(connection, intent);
                requireOriginalCohort(connection, prepared);
                for (var task : prepared.joinedTasks()) {
                    insertTask(connection, intent, task);
                }
                connection.commit();
            } catch (SQLException | RuntimeException | Error failure) {
                JdbcOperations.rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Failed to retain the prepared CDC Worker execution", failure);
        }
    }

    /** One original retained receipt, with its immutable original ownership and commit identity. */
    public record RetainedTask(String originalOwner, String originalIncarnation, long originalToken,
            String commitFingerprint, CdcPreparedExecution.JoinedTask joinedTask) { }

    /** Bounded observation; no receipt is inferred for a missing or expired execution. */
    public List<RetainedTask> observe(String executionId) {
        try (var connection = dataSource.getConnection()) {
            return readCohort(connection, executionId);
        } catch (SQLException failure) {
            throw new IllegalStateException("Failed to observe a prepared CDC Worker execution", failure);
        }
    }

    /** Confirms the actual existing successor only if its original cohort and checkpoint remain exact. */
    public boolean confirmRecovered(ExecutionAnchor claim, List<RetainedTask> observed) {
        if (observed.isEmpty() || observed.size() > CdcPreparedExecution.MAX_TASKS) return false;
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                JdbcExecutionIdentityLock.lock(connection, claim.executionId());
                var actual = readCohort(connection, claim.executionId());
                if (!sameCohort(actual, observed)) {
                    connection.rollback();
                    return false;
                }
                boolean confirmed = confirmRecovery(connection, claim);
                connection.commit();
                return confirmed;
            } catch (SQLException | RuntimeException | Error failure) {
                JdbcOperations.rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Failed to confirm prepared CDC Worker recovery", failure);
        }
    }

    private static boolean confirmRecovery(Connection connection, ExecutionAnchor claim) throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT confirm_cdc_prepared_worker_recovery(?,?,?,?)")) {
            statement.setString(1, claim.executionId());
            statement.setString(2, claim.ownerId());
            statement.setString(3, claim.ownerIncarnation());
            statement.setLong(4, claim.fencingToken());
            try (var result = statement.executeQuery()) {
                return result.next() && result.getBoolean(1);
            }
        }
    }

    private static List<RetainedTask> readCohort(Connection connection, String executionId) throws SQLException {
        var result = new ArrayList<RetainedTask>();
        try (var statement = connection.prepareStatement("""
                SELECT original_owner,original_incarnation,original_token,commit_fingerprint,
                    task_id,attempt_sha256,compact_receipt
                FROM cdc_prepared_worker_execution WHERE execution_id=? ORDER BY task_id LIMIT ?
                """)) {
            statement.setString(1, executionId);
            statement.setInt(2, CdcPreparedExecution.MAX_TASKS + 1);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    result.add(new RetainedTask(rows.getString(1), rows.getString(2), rows.getLong(3),
                            rows.getString(4), new CdcPreparedExecution.JoinedTask(
                                    rows.getString(5), rows.getString(6), rows.getBytes(7))));
                }
            }
        }
        if (result.size() > CdcPreparedExecution.MAX_TASKS) {
            throw new IllegalStateException("Prepared CDC Worker cohort exceeds its original task budget");
        }
        return List.copyOf(result);
    }

    private static boolean sameCohort(List<RetainedTask> actual, List<RetainedTask> observed) {
        if (actual.size() != observed.size()) return false;
        for (int index = 0; index < actual.size(); index++) {
            var left = actual.get(index);
            var right = observed.get(index);
            var a = left.joinedTask();
            var b = right.joinedTask();
            if (!left.originalOwner().equals(right.originalOwner())
                    || !left.originalIncarnation().equals(right.originalIncarnation())
                    || left.originalToken() != right.originalToken()
                    || !left.commitFingerprint().equals(right.commitFingerprint())
                    || !a.taskId().equals(b.taskId()) || !a.attemptSha256().equals(b.attemptSha256())
                    || !Arrays.equals(a.compactReceipt(), b.compactReceipt())) return false;
        }
        return true;
    }

    private static void requireOriginalIntent(Connection connection, WriteCommitEntry intent) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT x.execution_id FROM execution_anchor x JOIN write_commit_journal j
                    ON j.query_id=x.execution_id JOIN write_commit_receipts r ON r.query_id=j.query_id
                WHERE x.execution_id=? AND x.owner_id=? AND x.owner_incarnation=? AND x.fencing_token=?
                    AND x.recovery_drain_state=0 AND x.expires_at>clock_timestamp()
                    AND j.owner_id=x.owner_id AND j.owner_incarnation=x.owner_incarnation
                    AND j.execution_fencing_token=x.fencing_token
                    AND j.state='PENDING' AND NOT j.publication_started
                    AND j.tenant_id=? AND j.commit_fingerprint=? AND r.commit_fingerprint=j.commit_fingerprint
                    AND r.state='PENDING' AND j.cdc_stream_id=? AND j.cdc_source_epoch=?
                    AND j.cdc_source_provider=? AND j.cdc_source_incarnation=?
                FOR UPDATE OF x
                """)) {
            statement.setString(1, intent.queryId());
            statement.setString(2, intent.ownerId());
            statement.setString(3, intent.ownerIncarnation());
            statement.setLong(4, intent.executionFencingToken());
            statement.setString(5, intent.tenantId());
            statement.setString(6, intent.commitFingerprint());
            statement.setString(7, intent.cdcSource().streamId());
            statement.setString(8, intent.cdcSource().sourceEpoch());
            var source = intent.cdcSource().physicalSource().orElseThrow();
            statement.setString(9, source.provider());
            statement.setString(10, source.incarnation());
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new IllegalStateException("Original CDC publication authority changed");
            }
        }
    }

    private static void requireOriginalCohort(Connection connection, CdcPreparedExecution prepared)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT count(*) FROM task_state_journal
                WHERE query_id=? AND admission_seal IS NOT NULL
                """)) {
            statement.setString(1, prepared.intent().queryId());
            try (var result = statement.executeQuery()) {
                if (!result.next() || result.getLong(1) != prepared.joinedTasks().size()) {
                    throw new IllegalStateException("Prepared CDC cohort differs from durable original issuance");
                }
            }
        }
    }

    private static void insertTask(Connection connection, WriteCommitEntry intent,
            CdcPreparedExecution.JoinedTask task) throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO cdc_prepared_worker_execution
                    (execution_id,original_owner,original_incarnation,original_token,
                     commit_fingerprint,task_id,attempt_sha256,compact_receipt)
                SELECT t.query_id,t.coordinator_id,t.owner_incarnation,t.owner_fencing_token,
                       ?,t.task_id,?,? FROM task_state_journal t
                WHERE t.query_id=? AND t.task_id=? AND t.admission_seal IS NOT NULL
                    AND t.coordinator_id=? AND t.owner_incarnation=? AND t.owner_fencing_token=?
                    AND t.canonical_drain_identity->>'attemptSha256'=?
                    AND t.canonical_drain_identity->>'remoteShuffle'='false'
                ON CONFLICT (execution_id,task_id) DO UPDATE SET task_id=EXCLUDED.task_id
                WHERE cdc_prepared_worker_execution.original_owner=EXCLUDED.original_owner
                  AND cdc_prepared_worker_execution.original_incarnation=EXCLUDED.original_incarnation
                  AND cdc_prepared_worker_execution.original_token=EXCLUDED.original_token
                  AND cdc_prepared_worker_execution.commit_fingerprint=EXCLUDED.commit_fingerprint
                  AND cdc_prepared_worker_execution.attempt_sha256=EXCLUDED.attempt_sha256
                  AND cdc_prepared_worker_execution.compact_receipt=EXCLUDED.compact_receipt
                """)) {
            statement.setString(1, intent.commitFingerprint());
            statement.setString(2, task.attemptSha256());
            statement.setBytes(3, task.compactReceipt());
            statement.setString(4, intent.queryId());
            statement.setString(5, task.taskId());
            statement.setString(6, intent.ownerId());
            statement.setString(7, intent.ownerIncarnation());
            statement.setLong(8, intent.executionFencingToken());
            statement.setString(9, task.attemptSha256());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("CDC joined task differs from durable original issuance");
            }
        }
    }
}
