package org.pangrova.persistence.table.postgresql.maintenance;

import org.pangrova.persistence.jdbc.operation.JdbcExecutionIdentityLock;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.WorkerCompactionStatus;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

import static org.pangrova.table.api.maintenance.WorkerCompactionStatus.ExecutionState;

/** Read-only observation of one original run. Page work is bounded by its existing admitted group limit. */
final class JdbcWorkerCompactionObservation {
    private static final String EXECUTION = """
            SELECT owner_id,owner_incarnation,fencing_token,expires_at>statement_timestamp() AS live
            FROM execution_anchor WHERE execution_id=?
            """;
    private static final String LEASE = """
            SELECT EXISTS(SELECT 1 FROM distributed_lease
                WHERE lease_key=? AND holder_id=? AND epoch=? AND expires_at>statement_timestamp())
            """;
    private static final String LATEST_PAGE = """
            WITH latest AS MATERIALIZED (
                SELECT run_id,page_ordinal,group_count,settled_at FROM compaction_pages WHERE run_id=?
                ORDER BY page_ordinal DESC LIMIT 1
            )
            SELECT p.page_ordinal,p.group_count,p.settled_at IS NOT NULL AS done,
                stages.groups,stages.issued,stages.drained,stages.settled
            FROM latest p CROSS JOIN LATERAL (
                SELECT count(*) AS groups,count(i.issuance_event_id) AS issued,
                    count(i.drained_at) AS drained,count(g.settled_at) AS settled
                FROM compaction_group_attempts g
                LEFT JOIN compaction_group_worker_issuances i USING(run_id,page_ordinal,group_ordinal)
                WHERE g.run_id=p.run_id AND g.page_ordinal=p.page_ordinal
            ) stages
            """;

    private JdbcWorkerCompactionObservation() {}

    static WorkerCompactionStatus.Observation read(Connection conn, TableMaintenanceRun original) throws SQLException {
        return new WorkerCompactionStatus.Observation(execution(conn, original), lease(conn, original),
                page(conn, original));
    }

    private static ExecutionState execution(Connection conn, TableMaintenanceRun original) throws SQLException {
        var admitted = original.details();
        if (!admitted.containsKey("compaction_owner_id") || !admitted.containsKey("compaction_owner_incarnation")
                || !admitted.containsKey("compaction_execution_fence")) return ExecutionState.UNAVAILABLE;
        try (var select = conn.prepareStatement(EXECUTION)) {
            select.setString(1, original.runId().toString());
            try (var rows = select.executeQuery()) {
                if (!rows.next()) {
                    return JdbcExecutionIdentityLock.isRetired(conn, original.runId().toString())
                            ? ExecutionState.RETIRED : ExecutionState.UNRESOLVED;
                }
                String owner = rows.getString("owner_id");
                if (!rows.getBoolean("live")) return ExecutionState.EXPIRED;
                boolean originalOwner = owner.equals(admitted.get("compaction_owner_id"))
                        && rows.getString("owner_incarnation").equals(admitted.get("compaction_owner_incarnation"))
                        && Long.toString(rows.getLong("fencing_token"))
                                .equals(admitted.get("compaction_execution_fence"));
                return originalOwner ? ExecutionState.ORIGINAL_ACTIVE : ExecutionState.RECOVERY_ACTIVE;
            }
        }
    }

    private static Optional<Boolean> lease(Connection conn, TableMaintenanceRun original) throws SQLException {
        var admitted = original.details();
        String holder = admitted.get("lease_holder");
        String epoch = admitted.get("lease_epoch");
        if (holder == null || epoch == null) return Optional.empty();
        try (var select = conn.prepareStatement(LEASE)) {
            select.setString(1, "table-maintenance:" + original.tableId());
            select.setString(2, holder);
            select.setLong(3, Long.parseLong(epoch));
            try (var rows = select.executeQuery()) {
                if (!rows.next()) throw new SQLException("Missing compaction lease observation");
                return Optional.of(rows.getBoolean(1));
            }
        }
    }

    private static Optional<WorkerCompactionStatus.Page> page(Connection conn, TableMaintenanceRun original)
            throws SQLException {
        try (var select = conn.prepareStatement(LATEST_PAGE)) {
            select.setObject(1, original.runId());
            try (var rows = select.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                if (rows.getLong("groups") != rows.getLong("group_count")) {
                    throw new SQLException("Compaction page differs from its durable group inventory");
                }
                return Optional.of(new WorkerCompactionStatus.Page(rows.getLong("page_ordinal"),
                        rows.getLong("groups"), rows.getLong("issued"), rows.getLong("drained"),
                        rows.getLong("settled"), rows.getBoolean("done")));
            }
        }
    }
}
