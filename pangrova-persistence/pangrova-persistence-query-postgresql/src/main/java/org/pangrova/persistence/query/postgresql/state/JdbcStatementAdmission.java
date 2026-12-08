package org.pangrova.persistence.query.postgresql.state;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.query.api.session.JournalSessionPayload;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.Set;

/** Original statement observation and validation on an existing execution-owned JDBC transaction. */
@org.pangrova.common.api.annotation.Internal
public final class JdbcStatementAdmission {
    private JdbcStatementAdmission() {}

    record AdmissionObservation(String state, String payload, String coordinator, String sql) {}

    static Optional<AdmissionObservation> observeAdmission(Connection connection, String queryId)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT latest.state, admission.session_json, admission.coordinator_id, admission.sql_text
                FROM query_state_journal latest
                LEFT JOIN LATERAL (
                    SELECT initial.session_json, initial.coordinator_id, initial.sql_text
                    FROM query_state_journal initial
                    WHERE initial.query_id = latest.query_id AND initial.state = 'QUEUED'
                    ORDER BY initial.id LIMIT 1
                ) admission ON TRUE
                WHERE latest.query_id = ?
                ORDER BY latest.id DESC LIMIT 1
                """)) {
            statement.setString(1, queryId);
            try (var rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(new AdmissionObservation(rows.getString("state"),
                        rows.getString("session_json"), rows.getString("coordinator_id"), rows.getString("sql_text")))
                        : Optional.empty();
            }
        }
    }

    /** Validates one live original Coordinator statement on the caller's already fenced transaction. */
    @org.pangrova.common.api.annotation.Internal
    public static void requireLiveStatement(Connection connection, ExecutionAnchor anchor,
            String tenant, String principal, String sql) throws SQLException {
        var admitted = observeAdmission(connection, anchor.executionId()).orElseThrow(
                () -> new SecurityException("No original query admission"));
        if (sql == null || !sql.equals(admitted.sql()) || !anchor.ownerId().equals(admitted.coordinator())
                || !Set.of("QUEUED", "PLANNING", "SCHEDULING", "RUNNING").contains(admitted.state())
                || !JournalSessionPayload.matchesAdmittedSubject(anchor.executionId(), tenant, principal,
                        admitted.payload())) {
            throw new SecurityException("Paimon CREATE requires its original admitted live statement subject");
        }
        try (var read = connection.prepareStatement("""
                SELECT 1 FROM execution_anchor a
                WHERE a.execution_id=? AND a.owner_id=? AND a.owner_incarnation=? AND a.fencing_token=?
                  AND a.coordinator_work_token=a.fencing_token AND a.recovery_drain_state=0
                  AND NOT EXISTS (
                    SELECT 1 FROM query_state_journal q WHERE q.query_id=a.execution_id AND q.state='QUEUED'
                    ORDER BY q.id OFFSET 1 LIMIT 1)
                """)) {
            read.setString(1, anchor.executionId());
            read.setString(2, anchor.ownerId());
            read.setString(3, anchor.ownerIncarnation());
            read.setLong(4, anchor.fencingToken());
            try (var rows = read.executeQuery()) {
                if (!rows.next()) throw new SecurityException("No exact original Coordinator statement reservation");
            }
        }
    }
}
