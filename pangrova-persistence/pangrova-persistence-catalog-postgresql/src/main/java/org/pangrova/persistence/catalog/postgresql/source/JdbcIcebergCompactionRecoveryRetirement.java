package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.jdbc.operation.JdbcExecutionIdentityLock;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;

/** Routes a retained Iceberg admission to the existing no-dispatch successor decision only. */
@Internal
public final class JdbcIcebergCompactionRecoveryRetirement {
    private static final int UUID_LENGTH = 36;
    private static final String ORIGINAL = """
            FROM iceberg_compaction_admissions a
            JOIN table_control_maintenance_run r ON r.run_id=a.run_id
            WHERE a.run_id=? AND r.details->>'compaction_execution'='WORKER'
              AND r.actor=a.actor AND r.version_before=a.version_before
              AND r.details->>'lease_holder'=a.lease_holder AND r.details->>'lease_epoch'=a.lease_epoch::text
              AND (r.state='RUNNING' OR (r.state='FAILED' AND r.details->>'compaction_recovery' IN
                   ('RETIRED_BEFORE_FIRST_PAGE','RETIRED_BEFORE_FIRST_WORKER')))
            """;
    private final DataSource data;

    public JdbcIcebergCompactionRecoveryRetirement(DataSource data) {
        this.data = Objects.requireNonNull(data);
    }

    /** Advisory only. No current table name or successor lease may substitute for the original admission. */
    public boolean ownsOriginal(ExecutionAnchor claim) {
        UUID run = runId(claim);
        if (run == null) return false;
        try (var c = data.getConnection(); var query = c.prepareStatement("SELECT 1 " + ORIGINAL)) {
            query.setObject(1, run);
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot route original Iceberg compaction recovery", failure);
        }
    }

    /** The database fences the successor and rejects any issuance, object, settlement or live original lease. */
    public boolean confirmUnstarted(ExecutionAnchor claim) {
        UUID run = runId(claim);
        if (run == null) return false;
        try (var c = data.getConnection()) {
            c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            c.setAutoCommit(false);
            try {
                JdbcExecutionIdentityLock.lock(c, claim.executionId());
                boolean confirmed = confirm(c, run, claim);
                c.commit();
                return confirmed;
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(c, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot confirm unstarted Iceberg compaction retirement", failure);
        }
    }

    private static boolean confirm(Connection c, UUID run, ExecutionAnchor claim) throws SQLException {
        try (var query = c.prepareStatement(
                "SELECT confirm_unstarted_worker_compaction_drained(a.run_id,?,?,?) " + ORIGINAL)) {
            query.setString(1, claim.ownerId());
            query.setString(2, claim.ownerIncarnation());
            query.setLong(3, claim.fencingToken());
            query.setObject(4, run);
            try (var rows = query.executeQuery()) {
                return rows.next() && rows.getBoolean(1);
            }
        }
    }

    private static UUID runId(ExecutionAnchor claim) {
        if (claim.executionId().length() != UUID_LENGTH) return null;
        try {
            var id = UUID.fromString(claim.executionId());
            return id.toString().equals(claim.executionId()) ? id : null;
        } catch (IllegalArgumentException notMaintenance) {
            return null;
        }
    }
}
