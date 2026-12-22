package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

/** The construction ledger owns both the admitted physical table and the accepted Iceberg membership. */
final class JdbcIcebergScalarPins {
    private JdbcIcebergScalarPins() {}

    static void bind(Connection c, SourceCatalogDeployment deployment, SourceTableKey key,
            RetainedIcebergSnapshot.Identity identity, SnapshotPinOwner owner, PhysicalSourceOwner physical,
            boolean release) throws SQLException {
        var selected = JdbcIcebergRetainedSnapshots.selectRetained(c, deployment, key,
                OptionalLong.of(identity.snapshot())).orElseThrow();
        var actual = selected.forRead();
        String expected = Sha256Digests.sha256Hex(identity.tableUuid() + "\0" + identity.tableRoot() + "\0EMPTY");
        if (!identity.equals(actual.identity()) || !Sha256Digests.equalSha256(expected, physical.identity())) {
            throw new IllegalStateException("Iceberg scalar attempt differs from its original physical source");
        }
        String fingerprint = selected.retained().plan().fingerprint();
        String sql = release
                ? "SELECT 1 FROM index_scalar_snapshot_pins WHERE state='RELEASING' "
                : "UPDATE index_scalar_snapshot_pins SET iceberg_fingerprint=? WHERE state='INTENDED' ";
        try (var query = c.prepareStatement(sql + """
                AND index_id=? AND generation=? AND attempt_owner=? AND source_snapshot=?
                AND tenant_id=? AND catalog_name=? AND schema_name=? AND table_name=? AND physical_owner_identity=?
                AND (iceberg_fingerprint IS NULL OR iceberg_fingerprint=?)
                """ + (release ? " FOR SHARE" : " RETURNING 1"))) {
            int i = 1;
            if (!release) query.setString(i++, fingerprint);
            query.setString(i++, owner.indexId());
            query.setInt(i++, owner.generation());
            query.setString(i++, owner.attemptId());
            query.setString(i++, Long.toString(identity.snapshot()));
            query.setString(i++, key.tenant());
            query.setString(i++, deployment.catalog());
            query.setString(i++, key.table().schema());
            query.setString(i++, key.table().table());
            query.setString(i++, physical.identity());
            query.setString(i, fingerprint);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Missing original Iceberg scalar retention claim");
            }
        }
    }

    static List<SnapshotPinReference> list(Connection c, SourceCatalogDeployment deployment, SourceTableKey key,
            Optional<String> index) throws SQLException {
        JdbcCatalogWriteGuard.requireCatalog(c, key.tenant(), deployment);
        try (var query = c.prepareStatement("""
                SELECT p.source_snapshot,p.index_id,p.generation,p.attempt_owner FROM index_scalar_snapshot_pins p
                JOIN iceberg_catalog_publications a ON a.fingerprint=p.iceberg_fingerprint
                JOIN write_commit_reserved_objects s ON s.reservation=a.metadata_slot
                WHERE p.state<>'RELEASED' AND p.tenant_id=? AND p.catalog_name=? AND p.schema_name=? AND p.table_name=?
                  AND s.catalog_incarnation=? AND s.catalog_revision=?
                """ + (index.isPresent() ? " AND p.index_id=?" : "")
                + " ORDER BY p.index_id,p.generation,p.attempt_owner")) {
            query.setString(1, key.tenant());
            query.setString(2, deployment.catalog());
            query.setString(3, key.table().schema());
            query.setString(4, key.table().table());
            query.setString(5, deployment.incarnation());
            query.setLong(6, deployment.revision());
            if (index.isPresent()) query.setString(7, index.orElseThrow());
            var pins = new ArrayList<SnapshotPinReference>();
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    pins.add(new SnapshotPinReference(rows.getString(1),
                            new SnapshotPinOwner(rows.getString(2), rows.getInt(3), rows.getString(4))));
                }
            }
            return List.copyOf(pins);
        }
    }
}
