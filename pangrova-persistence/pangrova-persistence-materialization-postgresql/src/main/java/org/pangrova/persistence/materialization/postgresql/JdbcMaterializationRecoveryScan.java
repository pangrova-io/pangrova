package org.pangrova.persistence.materialization.postgresql;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.persistence.materialization.api.lifecycle.ReconciliationScanPage;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Durable scheduling cursor; never an execution, publication or physical reclamation authority. */
final class JdbcMaterializationRecoveryScan {
    private static final String ACTIVE = "state IN ('PREPARING','BUILDING','COMMITTED','QUARANTINED')";
    private final JdbcMaterializationSql jdbc;

    JdbcMaterializationRecoveryScan(JdbcMaterializationSql jdbc) {
        this.jdbc = jdbc;
    }

    ReconciliationScanPage scan(Instant observedBefore, int limit) {
        if (observedBefore == null || limit < 1 || limit > 1024) {
            throw new IllegalArgumentException("Recovery scan requires a cutoff and a limit of 1..1024");
        }
        var cursor = jdbc.queryOne("readReconciliationCursor", """
                SELECT revision,last_attempt_id,upper_attempt_id FROM materialization.recovery_scan_cursor
                WHERE singleton
                """, statement -> { }, result -> new Cursor(result.getLong(1),
                        optionalId(result, "last_attempt_id"), optionalId(result, "upper_attempt_id")))
                .orElseThrow(() -> new IllegalStateException("Materialization recovery cursor is missing"));
        var upper = cursor.upper().or(() -> jdbc.queryOne("reconciliationUpper", """
                SELECT attempt_id FROM materialization.attempts WHERE
                """ + ACTIVE + " ORDER BY attempt_id DESC LIMIT 1", statement -> { },
                result -> new AttemptId(result.getObject("attempt_id", UUID.class))));
        if (upper.isEmpty()) {
            return new ReconciliationScanPage(cursor.revision(), upper, cursor.last(), 0, List.of(), true);
        }

        // Limit actual visited active rows before joining expensive evidence and checking eligibility.
        String lower = cursor.last().isPresent() ? " AND attempt_id > ?" : "";
        String sql = """
                WITH scan AS MATERIALIZED (
                    SELECT attempt_id FROM materialization.attempts WHERE
                """ + ACTIVE + lower + """
                    AND attempt_id <= ? ORDER BY attempt_id LIMIT ?
                ), eligible AS MATERIALIZED (SELECT
                """ + JdbcMaterializationRows.ATTEMPT_COLUMNS + """
                    FROM scan JOIN materialization.attempts a USING (attempt_id)
                    LEFT JOIN materialization.commit_evidence e ON e.attempt_id=a.attempt_id
                    WHERE a.state IN ('PREPARING','BUILDING','COMMITTED','QUARANTINED')
                      AND (NOT EXISTS(SELECT 1 FROM execution_anchor x
                              WHERE x.execution_id=a.execution_anchor AND x.expires_at>clock_timestamp())
                           OR (a.state='QUARANTINED' AND a.updated_at<?))
                ) SELECT scan.attempt_id AS scanned_attempt_id,eligible.*
                    FROM scan LEFT JOIN eligible USING (attempt_id) ORDER BY scan.attempt_id
                """;
        var rows = jdbc.queryList("scanReconciliationPage", sql, statement -> {
            int parameter = 1;
            if (cursor.last().isPresent()) statement.setObject(parameter++, cursor.last().orElseThrow().value());
            statement.setObject(parameter++, upper.orElseThrow().value());
            statement.setInt(parameter++, limit);
            setInstant(statement, parameter, observedBefore);
        }, result -> new Row(new AttemptId(result.getObject("scanned_attempt_id", UUID.class)),
                // The joined USING column is present even for an ineligible row; the required state is not.
                result.getString("state") == null ? Optional.empty()
                        : Optional.of(JdbcMaterializationRows.mapAttempt(result))));
        var last = rows.isEmpty() ? cursor.last() : Optional.of(rows.get(rows.size() - 1).id());
        return new ReconciliationScanPage(cursor.revision(), upper, last, rows.size(),
                rows.stream().flatMap(row -> row.candidate().stream()).toList(),
                rows.size() < limit || last.equals(upper));
    }

    boolean complete(ReconciliationScanPage page) {
        return jdbc.inTransaction("completeReconciliationPage", connection -> {
            try (var statement = connection.prepareStatement("""
                    UPDATE materialization.recovery_scan_cursor
                    SET revision=revision+1,last_attempt_id=?,upper_attempt_id=?
                    WHERE singleton AND revision=?
                    """)) {
                statement.setObject(1, page.exhausted() ? null : page.lastVisited().orElseThrow().value());
                statement.setObject(2, page.exhausted() ? null : page.upper().orElseThrow().value());
                statement.setLong(3, page.revision());
                return statement.executeUpdate() == 1;
            }
        });
    }

    private static Optional<AttemptId> optionalId(ResultSet result, String column) throws SQLException {
        return Optional.ofNullable(result.getObject(column, UUID.class)).map(AttemptId::new);
    }

    private record Cursor(long revision, Optional<AttemptId> last, Optional<AttemptId> upper) { }

    private record Row(AttemptId id, Optional<RefreshAttempt> candidate) { }
}
