package org.pangrova.persistence.table.postgresql.maintenance;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.table.api.exception.TableControlException;

import java.sql.Connection;
import java.sql.SQLException;

/** Live authority for original Worker plan writes and task enrollment. Read-only recovery does not use it. */
@Internal
public final class JdbcWorkerCompactionFence {
    private JdbcWorkerCompactionFence() {}

    /** Caller has locked the exact running maintenance row. Keep both original grants through commit. */
    public static void requireCurrent(Connection connection, ConnectorMaintenanceRun run) throws SQLException {
        if (connection.getAutoCommit()) {
            throw new IllegalArgumentException("Worker compaction requires the owning transaction");
        }
        // Materialize the row locks before checking database time. Waiting for a heartbeat must not
        // extend the fixed admission deadline or authorize a successor under the original grants.
        try (var query = connection.prepareStatement("""
                WITH grants AS MATERIALIZED (
                    SELECT x.expires_at AS execution_expiry, l.expires_at AS lease_expiry,
                           to_timestamp((r.details->>'compaction_deadline_ms')::bigint / 1000.0) AS deadline
                    FROM table_control_maintenance_run r
                    JOIN execution_anchor x ON x.execution_id=r.run_id::text
                    JOIN distributed_lease l ON l.lease_key='table-maintenance:'||r.table_id::text
                    WHERE r.run_id=? AND r.table_id=? AND r.state='RUNNING'
                      AND r.details->>'compaction_execution'='WORKER'
                      AND x.owner_id=r.details->>'compaction_owner_id'
                      AND x.owner_incarnation=r.details->>'compaction_owner_incarnation'
                      AND x.fencing_token::text=r.details->>'compaction_execution_fence'
                      AND x.recovery_drain_state=0
                      AND l.holder_id=r.details->>'lease_holder' AND l.epoch::text=r.details->>'lease_epoch'
                      AND l.holder_id=? AND l.epoch=?
                    FOR SHARE OF x,l
                )
                SELECT 1 FROM grants WHERE execution_expiry>clock_timestamp()
                  AND lease_expiry>clock_timestamp() AND deadline>clock_timestamp()
                """)) {
            query.setObject(1, run.runId());
            query.setObject(2, run.tableId());
            query.setString(3, run.holder());
            query.setLong(4, run.epoch());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) {
                    throw TableControlException.staleWrite("Original Worker compaction grants are no longer current");
                }
            }
        }
    }
}
