package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.IcebergInitialWriteSeed;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Selects the one original committed empty metadata member without fabricating a positive snapshot. */
final class JdbcIcebergInitialSeedReads {
    private JdbcIcebergInitialSeedReads() {}

    record Seed(IcebergInitialWriteSeed view, UUID controlTable, UUID slot, String fingerprint) {
        JdbcIcebergOriginalWriteReads.Prepared prepared() {
            return new JdbcIcebergOriginalWriteReads.Prepared(view.catalog(), controlTable,
                    IcebergOriginalWriteParent.fromInitial(view));
        }
    }

    static Optional<Seed> current(Connection c, SourceCatalogDeployment deployment, SourceTableKey key)
            throws SQLException {
        var selected = historical(c, deployment, key);
        if (selected.isEmpty()) return selected;
        var seed = selected.orElseThrow();
        try (var q = c.prepareStatement("""
                SELECT metadata_location,previous_metadata_location FROM iceberg_tables
                WHERE catalog_name=? AND table_namespace=? AND table_name=?
                  AND (iceberg_type='TABLE' OR iceberg_type IS NULL)
                FOR SHARE
                """)) {
            q.setString(1, deployment.catalog());
            q.setString(2, key.table().schema());
            q.setString(3, key.table().table());
            try (var rows = q.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Original Iceberg seed pointer is unavailable");
                boolean exact = seed.view().metadataUri().equals(rows.getString(1)) && rows.getString(2) == null;
                if (rows.next()) throw new IllegalStateException("Ambiguous original Iceberg seed pointer");
                if (!exact) {
                    // The terminal positive publication must be selected via the existing retained route.
                    return Optional.empty();
                }
            }
        }
        try (var q = c.prepareStatement("""
                SELECT 1 FROM iceberg_catalog_publications a
                JOIN write_commit_reserved_objects s ON s.reservation=a.metadata_slot
                WHERE s.control_table_id=? LIMIT 1
                """)) {
            q.setObject(1, seed.controlTable());
            try (var rows = q.executeQuery()) {
                if (rows.next()) throw new IllegalStateException("Original Iceberg empty pointer regressed");
            }
        }
        return selected;
    }

    static Optional<Seed> historical(Connection c, SourceCatalogDeployment deployment, SourceTableKey key)
            throws SQLException {
        JdbcCatalogWriteGuard.requireCatalog(c, key.tenant(), deployment);
        var declaration = JdbcCatalogWriteGuard.currentDeclaration(c, deployment);
        if (!"iceberg".equals(declaration.provider())) {
            throw new IllegalArgumentException("Expected exact Iceberg deployment");
        }
        // A legacy SDK table without original CREATE custody never becomes a seed.
        try (var q = c.prepareStatement("""
                SELECT s.reservation,s.fingerprint,s.control_table_id,s.format_table_uuid,s.provider,
                       s.storage_scope,s.table_root,s.uri,s.object_version,s.bytes,s.sha256
                FROM table_control_name_reservation n
                JOIN table_control_registry t ON t.table_id=n.table_id
                JOIN write_commit_reserved_objects s ON s.control_table_id=t.table_id
                WHERE n.catalog_name=? AND n.schema_name=? AND n.table_name=?
                  AND t.catalog_incarnation_id=? AND t.catalog_revision=? AND t.state='ACTIVE'
                  AND t.ownership_mode='MANAGED' AND t.provenance='CREATED' AND t.format='ICEBERG'
                  AND s.tenant_id=? AND s.catalog_name=t.catalog_name AND s.schema_name=t.schema_name
                  AND s.table_name=t.table_name AND s.catalog_incarnation=t.catalog_incarnation_id
                  AND s.catalog_revision=t.catalog_revision AND s.format_table_uuid::text=t.format_table_uuid
                  AND s.table_root=t.format_location AND iceberg_original_initial_seed(s)
                FOR SHARE OF t,n,s
                """)) {
            q.setString(1, deployment.catalog());
            q.setString(2, key.table().schema());
            q.setString(3, key.table().table());
            q.setString(4, deployment.incarnation());
            q.setLong(5, deployment.revision());
            q.setString(6, key.tenant());
            try (var rows = q.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                String root = rows.getString("table_root");
                String uri = rows.getString("uri");
                var scope = new CatalogObjectMembership.Scope(rows.getString("storage_scope"), root);
                var exact = new CatalogObjectMembership.ExactReceipt(uri, new ExactObjectRevision(
                        StorageType.valueOf(rows.getString("provider")), scope.namespaceId(),
                        URI.create(uri).getRawPath().substring(1), rows.getString("object_version"),
                        rows.getLong("bytes")), HexFormat.of().formatHex(rows.getBytes("sha256")));
                var inventory = CatalogObjectMembership.retained(scope,
                        List.of(exact.toMembershipReceipt(scope)).iterator());
                var view = new IcebergInitialWriteSeed(declaration, key,
                        rows.getObject("format_table_uuid", UUID.class), root, uri,
                        new RetainedIcebergSnapshot.Member(exact.revision(), exact.sha256()), inventory.digest(scope));
                var seed = new Seed(view, rows.getObject("control_table_id", UUID.class),
                        rows.getObject("reservation", UUID.class), rows.getString("fingerprint"));
                if (rows.next()) throw new IllegalStateException("Ambiguous original Iceberg CREATE seed");
                JdbcIcebergCatalogPublication.sameCatalog(c, declaration);
                return Optional.of(seed);
            }
        }
    }

    static JdbcIcebergCatalogPublication.Member inherited(Connection c, CatalogWriteObjectReservation.Plan plan,
            String baseUri) throws SQLException {
        var key = new SourceTableKey(plan.tenant(),
                new org.pangrova.connector.api.metadata.table.SchemaTableName(plan.schema(), plan.table()));
        var seed = current(c, plan.deployment(), key).orElseThrow(
                () -> new IllegalStateException("First original Iceberg INSERT lacks its committed empty seed"));
        var parent = IcebergOriginalWriteParent.fromInitial(seed.view());
        if (plan.baseSnapshot() != -1 || !seed.controlTable().equals(plan.controlTableId())
                || !seed.view().tableUuid().equals(plan.tableUuid()) || !baseUri.equals(seed.view().metadataUri())
                || parent.metadata().revision().provider() != plan.provider()) {
            throw new IllegalStateException("First original Iceberg INSERT differs from its committed empty seed");
        }
        return new JdbcIcebergCatalogPublication.Member(seed.slot(), seed.fingerprint(),
                parent.metadata().toMembershipReceipt(plan.scope()));
    }
}
