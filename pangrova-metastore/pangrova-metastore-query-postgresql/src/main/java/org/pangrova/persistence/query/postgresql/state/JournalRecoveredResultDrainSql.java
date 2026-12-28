package org.pangrova.persistence.query.postgresql.state;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent;
import org.pangrova.protocol.catalog.OriginalResultReadIntent;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;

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
            SELECT t.id, t.admission_seal, q.original_result_read_intent, q.original_adaptive_shuffle_intent
            FROM execution_anchor a
            JOIN query_state_journal q ON q.query_id = a.execution_id
            JOIN task_state_journal t ON t.query_id = a.execution_id
            WHERE a.execution_id = ? AND a.owner_incarnation = ? AND a.fencing_token = ?
              AND a.recovery_drain_state = 1 AND a.expires_at > clock_timestamp()
              AND q.state = 'QUEUED'
              AND (q.original_result_read_intent IS NOT NULL OR q.original_adaptive_shuffle_intent IS NOT NULL)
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
                var resultBytes = row.getBytes(3);
                var adaptiveBytes = row.getBytes(4);
                if (row.next() || !matchesIssuedPhase(
                        seal, resultBytes, adaptiveBytes, taskId, attemptSha256, encoded)) {
                    throw new IllegalArgumentException("Recovered query exit does not match the exact issued task");
                }
                return write(connection, id, encoded);
            }
        } catch (IOException invalid) {
            throw new SQLException("Invalid recovered result exit proof", invalid);
        }
    }

    private static boolean matchesIssuedPhase(TaskAdmissionSealRequest seal, byte[] resultBytes, byte[] adaptiveBytes,
            String taskId, String attemptSha256, byte[] encoded) throws IOException {
        if (adaptiveBytes != null) {
            var compute = OriginalAdaptiveShuffleIntent.decode(adaptiveBytes);
            if (compute.stageId() == seal.getAttempt().getStageId()) {
                return matchesAdaptive(seal, compute, taskId, attemptSha256, encoded);
            }
        }
        return resultBytes != null
                && matches(seal, OriginalResultReadIntent.decode(resultBytes), taskId, attemptSha256, encoded);
    }

    /** Retains the exact physical exit; the result handoff must separately require successful Native completion. */
    static boolean matchesAdaptive(TaskAdmissionSealRequest seal, OriginalAdaptiveShuffleIntent intent,
            String taskId, String attemptSha256, byte[] encoded) throws IOException {
        CanonicalTaskAdmissionSeals.validate(seal, taskId);
        var report = TaskReport.parseFrom(encoded);
        var attempt = seal.getAttempt();
        return report.getAttempt().equals(attempt)
                && Sha256Digests.matchesSha256(attempt.toByteArray(), attemptSha256)
                && intent.covers(attempt, intent.outputAllocation(), seal.getDeadlineEpochMs(), true)
                && Arrays.equals(encoded,
                        CanonicalTaskAdmissionSeals.compactExecutionDrainReceipt(report).toByteArray());
    }

    /** Reads the complete same-owner compute exit set under the caller's locked admission. */
    static List<Long> successfulAdaptiveExitRows(Connection connection, ExecutionAnchor claim,
            OriginalAdaptiveShuffleIntent intent) throws SQLException {
        if (connection.getAutoCommit() || !intent.queryId().equals(claim.executionId())
                || !intent.ownerId().equals(claim.ownerId()) || !intent.incarnation().equals(claim.ownerIncarnation())
                || intent.fence() != claim.fencingToken()) {
            return List.of();
        }
        try (var query = connection.prepareStatement("""
                SELECT task_id, admission_seal, recovery_drain_receipt,
                    canonical_drain_identity->>'attemptSha256', id
                FROM task_state_journal
                WHERE query_id = ? AND coordinator_id = ? AND owner_incarnation = ?
                    AND owner_fencing_token = ? AND stage_id = ? AND state = 'SCHEDULED'
                ORDER BY id LIMIT ?
                """)) {
            query.setString(1, claim.executionId());
            query.setString(2, claim.ownerId());
            query.setString(3, claim.ownerIncarnation());
            query.setLong(4, claim.fencingToken());
            query.setInt(5, intent.stageId());
            query.setInt(6, intent.partitions().size() + 1);
            try (var rows = query.executeQuery()) {
                var exact = new BitSet(intent.partitions().size());
                var ids = new ArrayList<Long>(intent.partitions().size());
                while (rows.next()) {
                    var sealed = rows.getBytes(2);
                    var receipt = rows.getBytes(3);
                    var digest = rows.getString(4);
                    if (sealed == null || receipt == null || digest == null) return List.of();
                    var seal = TaskAdmissionSealRequest.parseFrom(sealed);
                    int partition = seal.getAttempt().getPartitionId();
                    var actual = TaskReport.parseFrom(receipt);
                    if (partition < 0 || partition >= intent.partitions().size() || exact.get(partition)
                            || actual.getState() != TaskState.TASK_STATE_FINISHED
                            || actual.getReportOrigin() != TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE
                            || actual.getExecutionDrainState()
                                    != ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                            || !matchesAdaptive(seal, intent, rows.getString(1), digest, receipt)) return List.of();
                    exact.set(partition);
                    ids.add(rows.getLong(5));
                }
                return exact.cardinality() == intent.partitions().size() ? List.copyOf(ids) : List.of();
            }
        } catch (IOException | IllegalArgumentException invalid) {
            throw new SQLException("Invalid original adaptive exit cohort proof", invalid);
        }
    }

    /** Caller holds the exact anchor exclusively; only the complete terminal result cohort may be exempted. */
    static List<Long> provenResultRows(Connection connection, ExecutionAnchor claim) throws SQLException {
        try (var selected = connection.prepareStatement("""
                SELECT t.id, t.task_id, t.admission_seal, t.recovery_drain_receipt,
                       t.canonical_drain_identity->>'attemptSha256', q.original_result_read_intent,
                       q.original_adaptive_shuffle_intent
                FROM query_state_journal q JOIN task_state_journal t ON t.query_id = q.query_id
                WHERE q.query_id = ? AND q.state = 'QUEUED' AND q.original_result_read_intent IS NOT NULL
                  AND t.owner_fencing_token = ? AND t.coordinator_id = ? AND t.owner_incarnation = ?
                  AND t.admission_seal IS NOT NULL
                  AND EXISTS (SELECT 1 FROM query_state_journal terminal
                      WHERE terminal.query_id = q.query_id AND terminal.coordinator_id = t.coordinator_id
                        AND terminal.terminal_outcome IS NOT NULL
                        AND terminal.state IN ('FINISHED', 'FAILED', 'CANCELLED'))
                  AND NOT EXISTS (SELECT 1 FROM write_commit_journal w WHERE w.query_id = q.query_id)
                ORDER BY t.id LIMIT 33
                """)) {
            selected.setString(1, claim.executionId());
            selected.setLong(2, claim.fencingToken());
            selected.setString(3, claim.ownerId());
            selected.setString(4, claim.ownerIncarnation());
            try (var row = selected.executeQuery()) {
                if (!row.next()) return List.of();
                var intent = OriginalResultReadIntent.decode(row.getBytes(6));
                var adaptiveBytes = row.getBytes(7);
                var computeIntent = adaptiveBytes == null ? null : OriginalAdaptiveShuffleIntent.decode(adaptiveBytes);
                var computeOwner = computeIntent == null ? null
                        : JournalLiveReadCheckpointSql.adaptiveIssuingEvidence(claim, computeIntent);
                if (computeIntent != null && computeOwner == null) return List.of();
                var compute = computeIntent == null ? List.<Long>of()
                        : successfulAdaptiveExitRows(connection, computeOwner, computeIntent);
                if (computeIntent != null && compute.isEmpty()) return List.of();
                var exact = new BitSet(intent.partitions().size());
                var ids = new ArrayList<>(compute);
                int outputCount = 0;
                do {
                    if (compute.contains(row.getLong(1))) continue;
                    var seal = TaskAdmissionSealRequest.parseFrom(row.getBytes(3));
                    int partition = seal.getAttempt().getPartitionId();
                    byte[] receipt = row.getBytes(4);
                    if (receipt == null || partition < 0 || partition >= intent.partitions().size()
                            || exact.get(partition)
                            || !matches(seal, intent, row.getString(2), row.getString(5), receipt)) return List.of();
                    exact.set(partition);
                    ids.add(row.getLong(1));
                    outputCount++;
                } while (row.next());
                return outputCount == intent.partitions().size() ? List.copyOf(ids) : List.of();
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
                || !Sha256Digests.matchesSha256(attempt.toByteArray(), attemptSha256)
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
