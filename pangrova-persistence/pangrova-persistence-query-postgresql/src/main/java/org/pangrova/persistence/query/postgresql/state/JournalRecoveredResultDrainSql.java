package org.pangrova.persistence.query.postgresql.state;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.OriginalResultReadIntent;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;

/** Joins current result exits to the exact recovered issuance under the same anchor. */
final class JournalRecoveredResultDrainSql {
    private static final String ISSUANCE = """
            SELECT t.id, t.admission_seal, q.original_result_read_intent FROM execution_anchor a
            JOIN query_state_journal q ON q.query_id = a.execution_id
            JOIN task_state_journal t ON t.query_id = a.execution_id
            WHERE a.execution_id = ? AND a.owner_incarnation = ? AND a.fencing_token = ?
              AND a.recovery_drain_state = 1 AND a.expires_at > clock_timestamp()
              AND q.state = 'QUEUED' AND q.original_result_read_intent IS NOT NULL
              AND t.task_id = ? AND t.coordinator_id = a.owner_id
              AND t.owner_incarnation = a.owner_incarnation AND t.owner_fencing_token = a.fencing_token
              AND t.state = 'SCHEDULED' AND t.admission_seal IS NOT NULL
              AND t.canonical_drain_identity->>'attemptSha256' = ?
            FOR SHARE OF a
            """;

    private JournalRecoveredResultDrainSql() { }

    static boolean retain(Connection connection, String executionId, String taskId,
            String incarnation, long fence, String attemptSha256, byte[] encoded) throws SQLException {
        try (var selected = connection.prepareStatement(ISSUANCE)) {
            selected.setString(1, executionId);
            selected.setString(2, incarnation);
            selected.setLong(3, fence);
            selected.setString(4, taskId);
            selected.setString(5, attemptSha256);
            try (var row = selected.executeQuery()) {
                if (!row.next()) return false;
                long id = row.getLong(1);
                var seal = TaskAdmissionSealRequest.parseFrom(row.getBytes(2));
                var intent = OriginalResultReadIntent.decode(row.getBytes(3));
                if (row.next() || !matches(seal, intent, taskId, attemptSha256, encoded)) {
                    throw new IllegalArgumentException("Recovered result exit does not match the exact issued task");
                }
                return write(connection, id, encoded);
            }
        } catch (IOException invalid) {
            throw new SQLException("Invalid recovered result exit proof", invalid);
        }
    }

    /** Caller holds the exact anchor exclusively; only the complete terminal result cohort may be exempted. */
    static List<Long> provenResultRows(Connection connection, ExecutionAnchor claim) throws SQLException {
        try (var selected = connection.prepareStatement("""
                SELECT t.id, t.task_id, t.admission_seal, t.recovery_drain_receipt,
                       t.canonical_drain_identity->>'attemptSha256', q.original_result_read_intent
                FROM query_state_journal q JOIN task_state_journal t ON t.query_id = q.query_id
                WHERE q.query_id = ? AND q.state = 'QUEUED' AND q.original_result_read_intent IS NOT NULL
                  AND t.owner_fencing_token = ? AND t.coordinator_id = ? AND t.owner_incarnation = ?
                  AND t.admission_seal IS NOT NULL
                  AND EXISTS (SELECT 1 FROM query_state_journal terminal
                      WHERE terminal.query_id = q.query_id AND terminal.coordinator_id = t.coordinator_id
                        AND terminal.terminal_outcome IS NOT NULL
                        AND terminal.state IN ('FINISHED', 'FAILED', 'CANCELLED'))
                  AND NOT EXISTS (SELECT 1 FROM write_commit_journal w WHERE w.query_id = q.query_id)
                ORDER BY t.id LIMIT 17
                """)) {
            selected.setString(1, claim.executionId());
            selected.setLong(2, claim.fencingToken());
            selected.setString(3, claim.ownerId());
            selected.setString(4, claim.ownerIncarnation());
            try (var row = selected.executeQuery()) {
                if (!row.next()) return List.of();
                var intent = OriginalResultReadIntent.decode(row.getBytes(6));
                var exact = new BitSet(intent.partitions().size());
                var ids = new ArrayList<Long>(intent.partitions().size());
                do {
                    var seal = TaskAdmissionSealRequest.parseFrom(row.getBytes(3));
                    int partition = seal.getAttempt().getPartitionId();
                    byte[] receipt = row.getBytes(4);
                    if (receipt == null || partition < 0 || partition >= intent.partitions().size()
                            || exact.get(partition)
                            || !matches(seal, intent, row.getString(2), row.getString(5), receipt)) return List.of();
                    exact.set(partition);
                    ids.add(row.getLong(1));
                } while (row.next());
                return ids.size() == intent.partitions().size() ? List.copyOf(ids) : List.of();
            }
        } catch (IOException invalid) {
            throw new SQLException("Invalid recovered result cohort proof", invalid);
        }
    }

    private static boolean matches(TaskAdmissionSealRequest seal, OriginalResultReadIntent intent,
            String taskId, String attemptSha256, byte[] encoded) throws IOException {
        CanonicalTaskAdmissionSeals.validate(seal, taskId);
        var report = TaskReport.parseFrom(encoded);
        var compact = CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(report);
        var attempt = seal.getAttempt();
        int partition = attempt.getPartitionId();
        if (!Arrays.equals(encoded, compact.toByteArray()) || !report.getAttempt().equals(attempt)
                || !Sha256Digests.sha256Hex(attempt.toByteArray()).equals(attemptSha256)
                || partition < 0 || partition >= intent.partitions().size()) return false;
        var member = intent.partitions().get(partition);
        return seal.getDeadlineEpochMs() == member.deadlineEpochMs()
                && intent.covers(attempt, member.allocations().get(0), seal.getDeadlineEpochMs());
    }

    private static boolean write(Connection connection, long id, byte[] receipt) throws SQLException {
        try (var update = connection.prepareStatement("""
                UPDATE task_state_journal SET recovery_drain_receipt = COALESCE(recovery_drain_receipt, ?)
                WHERE id = ? AND (recovery_drain_receipt IS NULL OR recovery_drain_receipt = ?)
                """)) {
            update.setBytes(1, receipt);
            update.setLong(2, id);
            update.setBytes(3, receipt);
            if (update.executeUpdate() != 1) {
                throw new IllegalArgumentException("Recovered result exit receipt changed after acceptance");
            }
            return true;
        }
    }
}
