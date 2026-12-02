package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

/** Reopens immutable Iceberg membership inside the host's authorized read transaction. */
@Internal
public final class JdbcIcebergRetainedSnapshots {
    private JdbcIcebergRetainedSnapshots() {}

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
        if (accepted == null || accepted.outcome().publishedVersion() != snapshot) {
            throw new IllegalStateException("Iceberg snapshot has no matching committed publication receipt");
        }
        var inventory = new JdbcIcebergCatalogPublication.Inventory(plan);
        JdbcIcebergCatalogPublication.loadRetained(c, plan, accepted, inventory);
        return new IcebergCatalogPublication.Retained(plan, accepted.uri(), snapshot, accepted.sequence(),
                java.util.HexFormat.of().formatHex(accepted.outcome().manifestSha256()), inventory.receipts());
    }
}
