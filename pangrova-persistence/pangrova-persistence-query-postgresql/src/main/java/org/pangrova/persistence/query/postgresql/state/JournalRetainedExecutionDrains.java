package org.pangrova.persistence.query.postgresql.state;

import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

/** Additional retained-input evidence on the existing owned journal transactions. */
final class JournalRetainedExecutionDrains {
    private JournalRetainedExecutionDrains() { }

    static void localTask(Connection connection, String executionId, String taskId, String ownerIncarnation,
            long fencingToken, String attemptSha256, byte[] receipt) throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT materialization.record_retained_task_receipt(?,?,?,?,?,?,'LOCAL')")) {
            statement.setString(1, executionId);
            statement.setString(2, taskId);
            statement.setString(3, ownerIncarnation);
            statement.setLong(4, fencingToken);
            statement.setString(5, attemptSha256);
            statement.setBytes(6, receipt);
            statement.execute();
        }
        try (var statement = connection.prepareStatement(
                "SELECT record_compaction_task_drain(?,?,?,?,?,?,'LOCAL')")) {
            statement.setString(1, executionId);
            statement.setString(2, taskId);
            statement.setString(3, ownerIncarnation);
            statement.setLong(4, fencingToken);
            statement.setString(5, attemptSha256);
            statement.setBytes(6, receipt);
            statement.execute();
        }
    }

    static void terminal(Connection connection, ExecutionAnchor grant, UUID eventId, boolean recovered)
            throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT materialization.record_retained_execution_terminal(?,?,?,?,?,?)")) {
            statement.setString(1, grant.executionId());
            statement.setObject(2, eventId);
            statement.setString(3, grant.ownerId());
            statement.setString(4, grant.ownerIncarnation());
            statement.setLong(5, grant.fencingToken());
            statement.setBoolean(6, recovered);
            statement.execute();
        }
    }
}
