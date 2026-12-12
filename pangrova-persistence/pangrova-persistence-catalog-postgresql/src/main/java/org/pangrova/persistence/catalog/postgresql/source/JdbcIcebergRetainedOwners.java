package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.persistence.catalog.postgresql.enums.IcebergPublicationOwnerKind;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/** Hosts Dataset owners of V194 Iceberg publications; a release is not a physical reclamation grant. */
final class JdbcIcebergRetainedOwners {
    private JdbcIcebergRetainedOwners() {}

    private record Owner(String fingerprint, boolean acquired, boolean revoked) {}

    static void pin(Connection c, SourceCatalogDeployment deployment, SourceTableKey key,
            RetainedIcebergSnapshot.Identity expected, SnapshotPinOwner owner) throws SQLException {
        owner.requireRetainedSourceOwner();
        String fingerprint = selected(c, deployment, key, expected);
        insert(c, key, owner, fingerprint, true);
        requireActive(load(c, key, owner).orElseThrow(), fingerprint);
    }

    static void validate(Connection c, SourceCatalogDeployment deployment, SourceTableKey key,
            RetainedIcebergSnapshot.Identity expected, SnapshotPinOwner owner) throws SQLException {
        owner.requireRetainedSourceOwner();
        String fingerprint = selected(c, deployment, key, expected);
        requireActive(load(c, key, owner).orElseThrow(
                () -> new IllegalStateException("Iceberg retained source owner is absent")), fingerprint);
    }

    private static String selected(Connection c, SourceCatalogDeployment deployment, SourceTableKey key,
            RetainedIcebergSnapshot.Identity expected) throws SQLException {
        var actual = JdbcIcebergRetainedSnapshots.select(c, deployment, key, OptionalLong.of(expected.snapshot()))
                .orElseThrow(() -> new IllegalStateException("Iceberg retained source needs an accepted publication"));
        if (!actual.identity().equals(expected)) {
            throw new IllegalStateException("Iceberg retained source publication identity differs");
        }
        String fingerprint = original(c, deployment, key, expected.tableUuid(), expected.tableRoot(),
                expected.snapshot())
                .orElseThrow(() -> new IllegalStateException("Iceberg retained source publication receipt differs"));
        var accepted = JdbcIcebergCatalogPublication.accepted(c, fingerprint);
        if (accepted == null || accepted.ownerKind() != IcebergPublicationOwnerKind.WRITE
                || !accepted.uri().equals(expected.metadataUri()) || accepted.sequence() != expected.sequence()
                || accepted.snapshot() != expected.snapshot()
                || !accepted.membershipDigest().equals(expected.membershipDigest())) {
            throw new IllegalStateException("Iceberg retained source publication receipt differs");
        }
        return fingerprint;
    }

    static Optional<Boolean> retire(Connection c, SourceCatalogDeployment deployment, SourceTableKey key,
            long snapshot, TableIdentity table, SnapshotPinOwner owner, boolean uncertain) throws SQLException {
        owner.requireRetainedSourceOwner();
        if (!"ICEBERG".equals(table.format()) || !table.hasFormatUuid() || snapshot <= 0) {
            throw new IllegalArgumentException(
                    "Iceberg retained source retirement needs its original snapshot identity");
        }
        // Resolve the original accepted publication, even after its mutable SDK pointer has advanced.
        // Historical ordinary SDK tags have no catalog owner evidence and must not be inferred gone.
        var fingerprint = original(c, deployment, key, UUID.fromString(table.formatTableUuid()),
                table.location(), snapshot);
        if (fingerprint.isEmpty()) {
            if (load(c, key, owner).isPresent()) {
                throw new IllegalStateException(
                        "Recorded Iceberg retained source owner lost its original accepted receipt");
            }
            return Optional.empty();
        }
        if (uncertain) insert(c, key, owner, fingerprint.orElseThrow(), false);
        var row = load(c, key, owner);
        if (row.isEmpty()) return Optional.of(false);
        var actual = row.orElseThrow();
        requireFingerprint(actual, fingerprint.orElseThrow());
        if (actual.acquired() && !actual.revoked()) {
            try (var update = c.prepareStatement("""
                    UPDATE iceberg_retained_publication_owners SET revoked_at=CURRENT_TIMESTAMP
                    WHERE tenant_id=? AND owner_id=? AND fingerprint=? AND acquired AND revoked_at IS NULL
                    """)) {
                update.setString(1, key.tenant());
                update.setString(2, owner.id());
                update.setString(3, actual.fingerprint());
                if (update.executeUpdate() != 1) {
                    throw new IllegalStateException("Iceberg retained source owner retirement is unconfirmed");
                }
            }
        }
        // An acquired exact owner proves its own retirement; a tombstone-only row denies future acquisition
        // but cannot prove that an earlier ordinary SDK tag never existed.
        return Optional.of(actual.acquired());
    }

    private static Optional<String> original(Connection c, SourceCatalogDeployment deployment, SourceTableKey key,
            UUID uuid, String tableRoot, long snapshot) throws SQLException {
        JdbcCatalogWriteGuard.requireCatalog(c, key.tenant(), deployment);
        if (!"iceberg".equals(JdbcCatalogWriteGuard.currentDeclaration(c, deployment).provider())) {
            throw new IllegalArgumentException("Expected an Iceberg catalog");
        }
        try (var read = c.prepareStatement("""
                SELECT a.fingerprint FROM iceberg_catalog_publications a
                JOIN write_commit_reserved_objects s ON s.reservation=a.metadata_slot AND s.fingerprint=a.fingerprint
                JOIN write_commit_receipts r ON r.commit_fingerprint=a.fingerprint
                WHERE s.tenant_id=? AND s.catalog_name=? AND s.catalog_incarnation=? AND s.catalog_revision=?
                    AND s.schema_name=? AND s.table_name=? AND s.format_table_uuid=? AND s.table_root=?
                    AND a.snapshot_id=? AND s.provider='S3' AND s.state='VERIFIED' AND r.state='COMMITTED'
                    AND r.published_version=a.snapshot_id AND r.manifest_sha256=a.membership_sha256
                """)) {
            read.setString(1, key.tenant());
            read.setString(2, deployment.catalog());
            read.setString(3, deployment.incarnation());
            read.setLong(4, deployment.revision());
            read.setString(5, key.table().schema());
            read.setString(6, key.table().table());
            read.setObject(7, uuid);
            read.setString(8, tableRoot);
            read.setLong(9, snapshot);
            try (var rows = read.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                String value = rows.getString(1);
                if (rows.next()) {
                    throw new IllegalStateException("Ambiguous original Iceberg retained source publication");
                }
                return Optional.of(value);
            }
        }
    }

    private static void insert(Connection c, SourceTableKey key, SnapshotPinOwner owner, String fingerprint,
            boolean acquired) throws SQLException {
        try (var stmt = c.prepareStatement("""
                INSERT INTO iceberg_retained_publication_owners(tenant_id,owner_id,fingerprint,acquired,revoked_at)
                VALUES (?,?,?,?,CASE WHEN ? THEN NULL ELSE CURRENT_TIMESTAMP END)
                ON CONFLICT (tenant_id,owner_id) DO NOTHING
                """)) {
            stmt.setString(1, key.tenant());
            stmt.setString(2, owner.id());
            stmt.setString(3, fingerprint);
            stmt.setBoolean(4, acquired);
            stmt.setBoolean(5, acquired);
            stmt.executeUpdate();
        }
    }

    private static Optional<Owner> load(Connection c, SourceTableKey key, SnapshotPinOwner owner) throws SQLException {
        try (var stmt = c.prepareStatement("""
                SELECT fingerprint,acquired,revoked_at IS NOT NULL FROM iceberg_retained_publication_owners
                WHERE tenant_id=? AND owner_id=? FOR UPDATE
                """)) {
            stmt.setString(1, key.tenant());
            stmt.setString(2, owner.id());
            try (var rows = stmt.executeQuery()) {
                return rows.next() ? Optional.of(new Owner(rows.getString(1), rows.getBoolean(2), rows.getBoolean(3)))
                        : Optional.empty();
            }
        }
    }

    private static void requireFingerprint(Owner row, String fingerprint) {
        if (!row.fingerprint().equals(fingerprint)) {
            throw new IllegalStateException("Iceberg retained source owner differs from its original publication");
        }
    }

    private static void requireActive(Owner row, String fingerprint) {
        requireFingerprint(row, fingerprint);
        if (!row.acquired() || row.revoked()) {
            throw new IllegalStateException("Iceberg retained source owner is terminally revoked");
        }
    }
}
