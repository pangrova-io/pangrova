package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;

import java.sql.Connection;
import java.sql.SQLException;

/** Verifies original admission and locks the run and its current lease for the final catalog decision. */
final class JdbcIcebergMaintenanceFence {
    private static final int EPOCH_PARAMETER = 11;

    private JdbcIcebergMaintenanceFence() {}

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
                if (!rows.next()) throw new SecurityException("Iceberg maintenance run or lease is no longer current");
            }
        }
        // Consult PostgreSQL time after acquiring the row lock. A wait must not extend the lease.
        try (var clock = c.prepareStatement(
                "SELECT expires_at > clock_timestamp() FROM distributed_lease WHERE lease_key=?")) {
            clock.setString(1, lease);
            try (var rows = clock.executeQuery()) {
                if (!rows.next() || !rows.getBoolean(1)) {
                    throw new SecurityException("Iceberg maintenance lease expired");
                }
            }
        }
    }
}
