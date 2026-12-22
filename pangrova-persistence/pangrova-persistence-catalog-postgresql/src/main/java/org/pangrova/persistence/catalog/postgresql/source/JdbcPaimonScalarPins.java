package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinReference;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/** A scalar intent and its exact retained publication are locked together, including after HEAD advances. */
final class JdbcPaimonScalarPins implements SnapshotPinProvider {
    private static final String PREFIX = "paimon-scalar-v1:";
    private final JdbcPaimonCatalogSelection selection;
    private final SourceCatalogDeployment deployment;
    private final String tenant;

    JdbcPaimonScalarPins(JdbcPaimonCatalogSelection selection, SourceCatalogDeployment deployment, String tenant) {
        this.selection = selection;
        this.deployment = deployment;
        this.tenant = Objects.requireNonNull(tenant);
    }

    @Override public void pinSnapshot(String catalog, String schema, String table, String snapshot,
            SnapshotPinOwner owner) {
        throw new IllegalArgumentException("Managed Paimon requires the selected scalar physical source");
    }

    @Override public void unpinSnapshot(String catalog, String schema, String table, String snapshot,
            SnapshotPinOwner owner) {
        throw new IllegalArgumentException("Managed Paimon release requires a drained physical owner");
    }

    @Override public void pinScalarSnapshot(String catalog, String schema, String table, String snapshot,
            SnapshotPinOwner owner, PhysicalSourceOwner physicalOwner) {
        access(key(catalog, schema, table), snapshot, owner, Optional.of(physicalOwner), false,
                JdbcPaimonRetainedPublications::pin);
    }

    @Override public void unpinScalarSnapshot(String catalog, String schema, String table, String snapshot,
            SnapshotPinOwner owner, PhysicalSourceOwner physicalOwner) {
        access(key(catalog, schema, table), snapshot, owner, Optional.of(physicalOwner), true,
                JdbcPaimonRetainedPublications::revoke);
    }

    @Override public void validateSnapshotPin(String catalog, String schema, String table, String snapshot,
            SnapshotPinOwner owner) {
        access(key(catalog, schema, table), snapshot, owner, Optional.empty(), false,
                JdbcPaimonRetainedPublications::requireReadable);
    }

    private SourceTableKey key(String catalog, String schema, String table) {
        if (!deployment.catalog().equals(catalog)) throw new IllegalArgumentException("Wrong Paimon pin catalog");
        return new SourceTableKey(tenant, new SchemaTableName(schema, table));
    }

    private void access(SourceTableKey key, String token, SnapshotPinOwner owner,
            Optional<PhysicalSourceOwner> expected, boolean release, Operation operation) {
        long snapshot = Long.parseLong(token);
        if (snapshot <= 0 || !Long.toString(snapshot).equals(token)
                || !owner.equals(SnapshotPinOwner.fromId(owner.id()))) {
            throw new IllegalArgumentException("Noncanonical Paimon scalar pin");
        }
        selection.read(tenant, (c, catalog) -> {
            var selected = selection.select(c, key, OptionalLong.of(snapshot), catalog).orElseThrow(
                    () -> new IllegalStateException("Managed Paimon scalar source is no longer active"));
            var publication = selected.publication();
            var physical = PaimonServingCatalog.physicalOwner(publication.root());
            if (expected.isPresent() && !physical.equals(expected.orElseThrow())) {
                throw new IllegalStateException("Paimon scalar source incarnation changed");
            }
            requireAttempt(c, key, owner, token, physical, release);
            // A standard owner.id() always contains :generation: and can never address this namespace.
            operation.apply(c, publication, PREFIX + Sha256Digests.sha256Hex(owner.id()));
            return null;
        });
    }

    private void requireAttempt(Connection c, SourceTableKey key, SnapshotPinOwner owner, String token,
            PhysicalSourceOwner physical, boolean release) throws SQLException {
        String claim = release ? "" : """
                JOIN index_build_claims b ON b.index_id=p.index_id AND b.generation=p.generation
                  AND b.owner_id=p.attempt_owner
                """;
        try (var query = c.prepareStatement("SELECT 1 FROM index_scalar_snapshot_pins p " + claim + """
                WHERE p.index_id=? AND p.generation=? AND p.attempt_owner=? AND p.source_snapshot=?
                  AND p.tenant_id=? AND p.catalog_name=? AND p.schema_name=? AND p.table_name=?
                  AND p.physical_owner_identity=? AND p.state=? AND p.iceberg_fingerprint IS NULL FOR SHARE
                """)) {
            int i = 1;
            query.setString(i++, owner.indexId());
            query.setInt(i++, owner.generation());
            query.setString(i++, owner.attemptId());
            query.setString(i++, token);
            query.setString(i++, tenant);
            query.setString(i++, deployment.catalog());
            query.setString(i++, key.table().schema());
            query.setString(i++, key.table().table());
            query.setString(i++, physical.identity());
            query.setString(i, release ? "RELEASING" : "INTENDED");
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Missing original Paimon scalar pin attempt");
            }
        }
    }

    @Override public List<String> getPinnedSnapshots(String catalog, String schema, String table) {
        return list(key(catalog, schema, table), Optional.empty()).stream()
                .map(SnapshotPinReference::snapshotToken).distinct().toList();
    }

    @Override public List<SnapshotPinReference> getSnapshotPinsForIndex(String catalog, String schema,
            String table, String indexId) {
        return list(key(catalog, schema, table), Optional.of(indexId));
    }

    private List<SnapshotPinReference> list(SourceTableKey key, Optional<String> index) {
        return selection.read(tenant, (c, catalog) -> {
            var current = selection.select(c, key, OptionalLong.empty(), catalog).orElseThrow().publication();
            try (var query = c.prepareStatement("""
                    SELECT p.source_snapshot,p.index_id,p.generation,p.attempt_owner
                      FROM index_scalar_snapshot_pins p JOIN paimon_retained_publication_owners o
                        ON o.tenant_id=p.tenant_id AND o.revoked_at IS NULL
                       AND o.owner_id=?||encode(sha256(convert_to(p.index_id||':generation:'||p.generation||
                           ':attempt:'||p.attempt_owner,'UTF8')),'hex')
                      JOIN paimon_catalog_publications a ON a.fingerprint=o.fingerprint
                       AND a.snapshot_id::text=p.source_snapshot AND a.table_uuid=? AND a.branch='main'
                     WHERE p.tenant_id=? AND p.catalog_name=? AND p.schema_name=? AND p.table_name=?
                       AND p.physical_owner_identity=?
                    """ + (index.isPresent() ? " AND p.index_id=?" : "")
                    + " ORDER BY a.snapshot_id,p.index_id,p.generation,p.attempt_owner")) {
                int i = 1;
                query.setString(i++, PREFIX);
                query.setObject(i++, current.root().tableUuid());
                query.setString(i++, tenant);
                query.setString(i++, deployment.catalog());
                query.setString(i++, key.table().schema());
                query.setString(i++, key.table().table());
                query.setString(i++, PaimonServingCatalog.physicalOwner(current.root()).identity());
                if (index.isPresent()) query.setString(i, index.orElseThrow());
                var pins = new ArrayList<SnapshotPinReference>();
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        pins.add(new SnapshotPinReference(rows.getString(1),
                                new SnapshotPinOwner(rows.getString(2), rows.getInt(3), rows.getString(4))));
                    }
                }
                return List.copyOf(pins);
            }
        });
    }

    @FunctionalInterface
    private interface Operation {
        void apply(Connection c, PaimonRetainedPublication publication, String id) throws SQLException;
    }
}
