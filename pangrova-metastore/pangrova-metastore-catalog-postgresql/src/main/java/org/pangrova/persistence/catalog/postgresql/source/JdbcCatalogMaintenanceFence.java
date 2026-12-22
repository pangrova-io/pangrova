package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;

import java.sql.Connection;
import java.sql.SQLException;

/** Verifies original admission and locks the run and its current lease for the final catalog decision. */
final class JdbcCatalogMaintenanceFence {
    private static final int EPOCH_PARAMETER = 11;

    private JdbcCatalogMaintenanceFence() {}

    static void requireCurrent(Connection c, SourceCatalogDeployment deployment, SourceTableKey key, String principal,
            ConnectorMaintenanceRun run, boolean lockForDecision) throws SQLException {
        var lease = "table-maintenance:" + run.tableId();
        try (var lock = c.prepareStatement("""
                SELECT r.run_id FROM table_control_maintenance_run r
                JOIN table_control_name_reservation n ON n.table_id=r.table_id
                JOIN distributed_lease l ON l.lease_key=?
                WHERE r.table_id=? AND r.run_id=? AND n.catalog_name=? AND n.schema_name=? AND n.table_name=?
                  AND r.state='RUNNING' AND r.operation IN ('COMPACT','OPTIMIZE') AND r.actor=?
                  AND r.version_before=? AND r.details->>'maintenance_tenant'=?
                  AND r.details->>'lease_holder'=l.holder_id AND r.details->>'lease_epoch'=l.epoch::text
                  AND l.holder_id=? AND l.epoch=?
                """ + (lockForDecision ? " FOR SHARE OF r,l" : ""))) {
            lock.setString(1, lease);
            lock.setObject(2, run.tableId());
            lock.setObject(3, run.runId());
            lock.setString(4, deployment.catalog());
            lock.setString(5, key.table().schema());
            lock.setString(6, key.table().table());
            lock.setString(7, principal);
            lock.setString(8, run.versionBefore());
            lock.setString(9, key.tenant());
            lock.setString(10, run.holder());
            lock.setLong(EPOCH_PARAMETER, run.epoch());
            try (var rows = lock.executeQuery()) {
                if (!rows.next()) throw new SecurityException("Catalog maintenance run or lease is no longer current");
            }
        }
        // Consult PostgreSQL time after acquiring the row lock. A wait must not extend the lease.
        try (var clock = c.prepareStatement(
                "SELECT expires_at > clock_timestamp() FROM distributed_lease WHERE lease_key=?")) {
            clock.setString(1, lease);
            try (var rows = clock.executeQuery()) {
                if (!rows.next() || !rows.getBoolean(1)) {
                    throw new SecurityException("Catalog maintenance lease expired");
                }
            }
        }
    }
    /** Rechecks the original distributed Worker execution owner and finite grant on the same run. */
    static void requireWorkerCurrent(Connection connection, SourceCatalogDeployment deployment, SourceTableKey key,
            String principal, CompactionPlan plan, ExecutionAnchor owner) throws SQLException {
        requireWorkerCurrent(connection, deployment, key, principal, plan.run(), plan.budget(), owner);
    }

    /** Same original finite grant and owner, before the format SDK computes a plan. */
    static void requireWorkerCurrent(Connection connection, SourceCatalogDeployment deployment, SourceTableKey key,
            String principal, ConnectorMaintenanceRun run, CompactionPlan.Budget budget, ExecutionAnchor owner)
            throws SQLException {
        if (!run.runId().toString().equals(owner.executionId())) {
            throw new SecurityException("Maintenance execution differs from its original Worker run");
        }
        requireCurrent(connection, deployment, key, principal, run, true);
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM table_control_maintenance_run WHERE run_id=?
                  AND details->>'compaction_execution'='WORKER'
                  AND details->>'compaction_owner_id'=?
                  AND details->>'compaction_owner_incarnation'=?
                  AND details->>'compaction_execution_fence'=?
                  AND details->>'compaction_groups'=?
                  AND details->>'compaction_references'=?
                  AND details->>'compaction_input_files'=?
                  AND details->>'compaction_input_bytes'=?
                  AND details->>'compaction_working_bytes'=?
                  AND details->>'compaction_output_files'=?
                  AND details->>'compaction_output_bytes'=?
                  AND to_timestamp((details->>'compaction_deadline_ms')::bigint / 1000.0) > clock_timestamp()
                """)) {
            int p = 1;
            query.setObject(p++, run.runId());
            query.setString(p++, owner.ownerId());
            query.setString(p++, owner.ownerIncarnation());
            query.setString(p++, Long.toString(owner.fencingToken()));
            query.setString(p++, Integer.toString(budget.maxGroupsPerPage()));
            query.setString(p++, Integer.toString(budget.maxReferenceBytesPerPage()));
            query.setString(p++, Integer.toString(budget.maxInputFilesPerGroup()));
            query.setString(p++, Long.toString(budget.maxInputBytesPerGroup()));
            query.setString(p++, Long.toString(budget.maxWorkingSetBytesPerGroup()));
            query.setString(p++, Integer.toString(budget.maxOutputFilesPerGroup()));
            query.setString(p, Long.toString(budget.maxOutputBytesPerGroup()));
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new SecurityException("Original maintenance Worker owner or grant differs");
            }
        }
    }

    /** The metadata-only planning owner reopens all original durable run identities, never a stage receipt. */
    static void requirePlanningCurrent(Connection connection, SourceCatalogDeployment deployment,
            CompactionPlanningRequest admission, ExecutionAnchor owner) throws SQLException {
        var key = admission.key();
        requireWorkerCurrent(connection, deployment, key, admission.principal(),
                admission.run(), admission.budget(), owner);
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM table_control_maintenance_run WHERE run_id=?
                  AND details->>'compaction_catalog_sha256'=?
                  AND details->>'compaction_table_sha256'=?
                  AND details->>'compaction_security_sha256'=?
                  AND details->>'compaction_deadline_ms'=?
                """)) {
            query.setObject(1, admission.run().runId());
            query.setString(2, admission.catalogSha256());
            query.setString(3, admission.tableSha256());
            query.setString(4, admission.securitySha256());
            query.setString(5, Long.toString(admission.deadlineEpochMs()));
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new SecurityException("Original maintenance planning admission differs");
            }
        }
    }

}
