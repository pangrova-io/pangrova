package org.pangrova.testing.integration.control.file;

import org.pangrova.query.api.journal.TaskStateEvent;

import javax.sql.DataSource;
import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;

/** Seed the original sealed SCHEDULED row for V213/V215 before the real Worker publishes.
 * The modern task journal also writes compaction output, introduced in V249. */
final class StagePredecessorIssuance {
    private StagePredecessorIssuance() {}

    static void insert(DataSource db, TaskStateEvent event) {
        var issued = event.issuance();
        String sql = """
                WITH owner AS MATERIALIZED (
                    SELECT expires_at, recovery_drain_state FROM execution_anchor
                    WHERE execution_id=? AND owner_id=? AND owner_incarnation=? AND fencing_token=? FOR SHARE
                )
                INSERT INTO task_state_journal (
                    event_id, query_id, task_id, worker_id, state, stage_id, report_sequence, timestamp_ms,
                    coordinator_id, worker_host, worker_http_port, owner_incarnation, owner_fencing_token, admission_seal)
                SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? FROM owner
                WHERE expires_at > clock_timestamp() AND recovery_drain_state <> 2
                """;
        try (var connection = db.getConnection(); var statement = connection.prepareStatement(sql)) {
            int index = 0;
            statement.setString(++index, event.queryId());
            statement.setString(++index, event.context().coordinatorId());
            statement.setString(++index, issued.ownerIncarnation());
            statement.setLong(++index, issued.fencingToken());
            statement.setObject(++index, event.context().eventId());
            statement.setString(++index, event.queryId());
            statement.setString(++index, event.taskId());
            statement.setString(++index, event.workerId());
            statement.setString(++index, event.state());
            statement.setInt(++index, event.stageId());
            statement.setLong(++index, event.reportSequence());
            statement.setLong(++index, event.context().timestampMs());
            statement.setString(++index, event.context().coordinatorId());
            statement.setString(++index, issued.workerHost());
            statement.setInt(++index, issued.workerHttpPort());
            statement.setString(++index, issued.ownerIncarnation());
            statement.setLong(++index, issued.fencingToken());
            statement.setBytes(++index, issued.admissionSeal());
            assertThat(statement.executeUpdate()).isOne();
        } catch (SQLException failure) {
            throw new AssertionError("Could not seed sealed predecessor issuance", failure);
        }
    }
}
