package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.persistence.jdbc.operation.JdbcExecutionIdentityLock;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;
import org.pangrova.persistence.workflow.api.maintenance.IcebergCompactionRecoveryRetirement;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;

/** Routes a retained Iceberg admission to its own successor and physical retirement decisions. */
@Internal
public final class JdbcIcebergCompactionRecoveryRetirement implements IcebergCompactionRecoveryRetirement {
    private static final int UUID_LENGTH = 36;
    private static final String ORIGINAL = """
            FROM iceberg_compaction_admissions a
            JOIN table_control_maintenance_run r ON r.run_id=a.run_id
            WHERE a.run_id=? AND r.details->>'compaction_execution'='WORKER'
              AND r.actor=a.actor AND r.version_before=a.version_before
              AND r.details->>'lease_holder'=a.lease_holder AND r.details->>'lease_epoch'=a.lease_epoch::text
              AND (r.state IN ('RUNNING','SUCCEEDED','SKIPPED') OR (r.state='FAILED'
                   AND r.details->>'compaction_recovery' IN
                   ('RETIRED_BEFORE_FIRST_PAGE','RETIRED_BEFORE_FIRST_WORKER')))
            """;
    private final JdbcConnectionSource connections;

    public JdbcIcebergCompactionRecoveryRetirement(DataSource data) {
        this.connections = Objects.requireNonNull(data)::getConnection;
    }

    /** Advisory only. No current table name or successor lease may substitute for the original admission. */
    @Override
    public boolean ownsOriginal(ExecutionAnchor claim) {
        UUID run = runId(claim);
        if (run == null) return false;
        try (var c = connections.open(); var query = c.prepareStatement("SELECT 1 " + ORIGINAL)) {
            query.setObject(1, run);
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot route original Iceberg compaction recovery", failure);
        }
    }

    /** A pending final page may wait only when every original attempt has both a drain and output. */
    @Override
    public boolean awaitsPublication(ExecutionAnchor claim) {
        UUID run = runId(claim);
        if (run == null) return false;
        try (var c = connections.open(); var query = c.prepareStatement("SELECT 1 " + ORIGINAL + """
                AND r.state='RUNNING' AND r.operation='COMPACT'
                AND EXISTS (SELECT 1 FROM compaction_pages p WHERE p.run_id=r.run_id
                            AND p.page_content->'next'='null'::jsonb)
                AND NOT EXISTS (SELECT 1 FROM compaction_pages p WHERE p.run_id=r.run_id AND p.settled_at IS NULL
                    AND (p.page_content->'next' IS DISTINCT FROM 'null'::jsonb OR p.group_count=0
                         OR EXISTS (SELECT 1 FROM compaction_group_attempts g
                             LEFT JOIN compaction_group_worker_issuances i USING (run_id,page_ordinal,group_ordinal)
                             WHERE g.run_id=p.run_id AND g.page_ordinal=p.page_ordinal AND (i.drained_at IS NULL
                                OR NOT EXISTS (SELECT 1 FROM task_state_journal j
                                    WHERE j.query_id=i.run_id::text AND j.task_id=i.task_id
                                      AND j.compaction_stage_output->>'issuanceEventId'=g.attempt_id::text)))))
                AND NOT EXISTS (SELECT 1 FROM compaction_prepared_plan_pages p WHERE p.run_id=r.run_id)
                AND EXISTS (SELECT 1 FROM compaction_group_attempts g WHERE g.run_id=r.run_id)
                """)) {
            query.setObject(1, run);
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot observe Iceberg successor publication", failure);
        }
    }

    @Override
    public boolean confirmTerminal(ExecutionAnchor claim) {
        return confirm(claim, true);
    }

    /** The database fences the successor and rejects any issuance, object, settlement or live original lease. */
    @Override
    public boolean confirmUnstarted(ExecutionAnchor claim) {
        return confirm(claim, false);
    }

    private boolean confirm(ExecutionAnchor claim, boolean terminal) {
        UUID run = runId(claim);
        if (run == null) return false;
        try (var c = connections.open()) {
            c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            c.setAutoCommit(false);
            try {
                JdbcExecutionIdentityLock.lock(c, claim.executionId());
                boolean confirmed = confirm(c, run, claim, terminal);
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

    private static boolean confirm(Connection c, UUID run, ExecutionAnchor claim, boolean terminal)
            throws SQLException {
        String decision = terminal ? "SELECT confirm_iceberg_compaction_recovery_drained(a.run_id,?,?,?) "
                : "SELECT confirm_unstarted_worker_compaction_drained(a.run_id,?,?,?) ";
        try (var query = c.prepareStatement(decision + ORIGINAL)) {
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
