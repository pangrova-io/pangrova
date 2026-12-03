package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/** Reopens immutable Iceberg membership inside the host's authorized read transaction. */
@Internal
public final class JdbcIcebergRetainedSnapshots {
    private JdbcIcebergRetainedSnapshots() {}

    record Selection(SourceCatalogDeclaration declaration, IcebergCatalogPublication.Retained retained) {
        RetainedIcebergSnapshot forRead() { return retained.forRead(declaration); }
    }

    static Optional<RetainedIcebergSnapshot> select(Connection c, SourceCatalogDeployment deployment,
            SourceTableKey key, OptionalLong selected) throws SQLException {
        return selectRetained(c, deployment, key, selected).map(Selection::forRead);
    }

    static Optional<Selection> selectRetained(Connection c, SourceCatalogDeployment deployment,
            SourceTableKey key, OptionalLong selected) throws SQLException {
        JdbcCatalogWriteGuard.requireCatalog(c, key.tenant(), deployment);
        var declaration = JdbcCatalogWriteGuard.currentDeclaration(c, deployment);
        if (!"iceberg".equals(declaration.provider())) {
            throw new IllegalArgumentException("Expected Iceberg deployment");
        }
        // Legacy catalogs may use a different database or a different SDK schema. Probe only the
        // local publication tables until the exact managed table has an accepted publication here.
        UUID controlTable;
        UUID tableUuid;
        try (var find = c.prepareStatement("""
                SELECT t.table_id, t.format_table_uuid
                FROM table_control_name_reservation n JOIN table_control_registry t ON t.table_id=n.table_id
                WHERE n.catalog_name=? AND n.schema_name=? AND n.table_name=?
                  AND t.catalog_incarnation_id=? AND t.catalog_revision=?
                  AND EXISTS (SELECT 1 FROM iceberg_catalog_publications a
                    JOIN write_commit_reserved_objects s ON s.reservation=a.metadata_slot
                    WHERE s.control_table_id=t.table_id)
                FOR SHARE OF t,n
                """)) {
            find.setString(1, deployment.catalog());
            find.setString(2, key.table().schema());
            find.setString(3, key.table().table());
            find.setString(4, deployment.incarnation());
            find.setLong(5, deployment.revision());
            try (var rows = find.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                controlTable = rows.getObject(1, UUID.class);
                tableUuid = UUID.fromString(rows.getString(2));
                if (rows.next()) throw new IllegalStateException("Ambiguous Iceberg control table");
            }
        }
        JdbcIcebergCatalogPublication.sameCatalog(c, declaration);
        long head;
        try (var read = c.prepareStatement("""
                SELECT a.snapshot_id FROM iceberg_tables t
                JOIN write_commit_reserved_objects s ON s.uri=t.metadata_location AND s.control_table_id=?
                JOIN iceberg_catalog_publications a ON a.metadata_slot=s.reservation
                WHERE t.catalog_name=? AND t.table_namespace=? AND t.table_name=?
                  AND (t.iceberg_type='TABLE' OR t.iceberg_type IS NULL)
                FOR SHARE OF t
                """)) {
            read.setObject(1, controlTable);
            read.setString(2, deployment.catalog());
            read.setString(3, key.table().schema());
            read.setString(4, key.table().table());
            try (var rows = read.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Iceberg JDBC pointer has no accepted publication");
                head = rows.getLong(1);
                if (rows.next()) throw new IllegalStateException("Ambiguous Iceberg JDBC pointer");
            }
        }
        var result = load(c, declaration, key.tenant(), controlTable, tableUuid, selected.orElse(head));
        return Optional.of(new Selection(declaration, result));
    }

    static boolean lockForRewrite(Connection c, SourceCatalogDeployment deployment, SourceTableKey key)
            throws SQLException {
        JdbcCatalogWriteGuard.requireCatalog(c, key.tenant(), deployment);
        return tableEnrollment(c, deployment, key.table(), true);
    }

    /** Denial-only classification for host-owned, already-authorized connector lifecycle operations. */
    static boolean isEnrolled(Connection c, SourceCatalogDeployment deployment, SchemaTableName table,
            boolean lockForMutation) throws SQLException {
        try (var catalog = c.prepareStatement("""
                SELECT 1 FROM catalog_definitions
                WHERE name=? AND incarnation_id=? AND revision=? AND state='ACTIVE' AND provider='iceberg'
                FOR SHARE
                """)) {
            catalog.setString(1, deployment.catalog());
            catalog.setString(2, deployment.incarnation());
            catalog.setLong(3, deployment.revision());
            try (var rows = catalog.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Iceberg catalog deployment is no longer current");
            }
        }
        return tableEnrollment(c, deployment, table, lockForMutation);
    }

    private static boolean tableEnrollment(Connection c, SourceCatalogDeployment deployment, SchemaTableName table,
            boolean lockForMutation) throws SQLException {
        UUID controlTable;
        // Acceptance locks the same physical control row FOR SHARE until its publication commits.
        try (var lock = c.prepareStatement("""
                SELECT t.table_id FROM table_control_name_reservation n
                JOIN table_control_registry t ON t.table_id=n.table_id
                WHERE n.catalog_name=? AND n.schema_name=? AND n.table_name=?
                """ + (lockForMutation ? " FOR UPDATE OF t" : ""))) {
            lock.setString(1, deployment.catalog());
            lock.setString(2, table.schema());
            lock.setString(3, table.table());
            try (var rows = lock.executeQuery()) {
                if (!rows.next()) return false;
                controlTable = rows.getObject(1, UUID.class);
            }
        }
        // A separate READ COMMITTED statement sees a concurrent publication that held the lock first.
        try (var read = c.prepareStatement("""
                SELECT 1 FROM iceberg_catalog_publications a
                JOIN write_commit_reserved_objects s ON s.reservation=a.metadata_slot
                WHERE s.control_table_id=? LIMIT 1
                """)) {
            read.setObject(1, controlTable);
            try (var rows = read.executeQuery()) {
                return rows.next();
            }
        }
    }

    /** Loads the accepted snapshot and its versioned inventory using the caller's transaction. */
    public static IcebergCatalogPublication.Retained load(Connection c, SourceCatalogDeclaration declaration,
            String tenant, UUID controlTable, UUID tableUuid, long snapshot) throws SQLException {
        if (c.getAutoCommit() || snapshot <= 0 || !"iceberg".equals(declaration.provider())) {
            throw new IllegalArgumentException("Retained Iceberg reads require a transaction and selected snapshot");
        }
        var deployment = declaration.deployment();
        JdbcCatalogWriteGuard.requireCatalog(c, tenant, deployment);
        if (!declaration.equals(JdbcCatalogWriteGuard.currentDeclaration(c, deployment))) {
            throw new SecurityException("Iceberg read deployment differs from its current catalog");
        }
        CatalogWriteObjectReservation.Plan plan;
        try (var read = c.prepareStatement("""
                SELECT s.* FROM iceberg_catalog_publications a
                JOIN write_commit_reserved_objects s ON s.reservation=a.metadata_slot AND s.fingerprint=a.fingerprint
                WHERE s.control_table_id=? AND s.format_table_uuid=? AND a.snapshot_id=?
                """)) {
            read.setObject(1, controlTable);
            read.setObject(2, tableUuid);
            read.setLong(3, snapshot);
            try (var row = read.executeQuery()) {
                if (!row.next() || !deployment.catalog().equals(row.getString("catalog_name"))
                        || !deployment.incarnation().equals(row.getString("catalog_incarnation"))
                        || deployment.revision() != row.getLong("catalog_revision")
                        || !tenant.equals(row.getString("tenant_id"))) {
                    throw new IllegalStateException("No accepted Iceberg snapshot within the selected deployment");
                }
                plan = new CatalogWriteObjectReservation.Plan(row.getString("execution_id"),
                        row.getString("fingerprint"), deployment, tenant, row.getString("schema_name"),
                        row.getString("table_name"), controlTable, tableUuid, row.getLong("base_snapshot"),
                        StorageType.valueOf(row.getString("provider")), new CatalogObjectMembership.Scope(
                                row.getString("storage_scope"), row.getString("table_root")));
                if (row.next()) throw new IllegalStateException("Ambiguous accepted Iceberg snapshot");
            }
        }
        JdbcWriteCommitObjectAuthority.requireManagedTable(c, plan);
        var accepted = JdbcIcebergCatalogPublication.accepted(c, plan.fingerprint());
        if (accepted == null || accepted.snapshot() != snapshot) {
            throw new IllegalStateException("Iceberg snapshot has no matching committed publication receipt");
        }
        var inventory = new JdbcIcebergCatalogPublication.Inventory(plan);
        JdbcIcebergCatalogPublication.loadRetained(c, plan, accepted, inventory);
        return new IcebergCatalogPublication.Retained(plan, accepted.uri(), snapshot, accepted.sequence(),
                accepted.membershipDigest(), inventory.receipts());
    }
}
