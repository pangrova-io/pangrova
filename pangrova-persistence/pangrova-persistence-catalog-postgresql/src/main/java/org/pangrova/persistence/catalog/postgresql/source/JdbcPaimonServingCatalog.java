package org.pangrova.persistence.catalog.postgresql.source;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import javax.sql.DataSource;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;

/** Reads the same exclusive heads, publications and owner rows used by append CAS. */
public final class JdbcPaimonServingCatalog implements PaimonServingCatalog {
    private static final String SOURCES = """
            FROM paimon_catalog_heads h JOIN table_control_name_reservation n
              ON n.catalog_name=h.catalog_name AND n.schema_name=h.schema_name AND n.table_name=h.table_name
            JOIN table_control_registry t ON t.table_id=n.table_id AND t.format='PAIMON'
              AND (t.catalog_name,t.schema_name,t.table_name)=(h.catalog_name,h.schema_name,h.table_name)
              AND t.state='ACTIVE' AND t.ownership_mode='MANAGED' AND t.format_table_uuid=h.table_uuid::text
              AND t.format_location=h.table_root AND t.catalog_incarnation_id=h.catalog_incarnation
              AND t.catalog_revision=h.catalog_revision
            JOIN catalog_definitions d ON d.name=h.catalog_name AND d.deployment_use='SERVING'
            WHERE h.catalog_name=? AND h.catalog_incarnation=? AND h.catalog_revision=? AND h.tenant_id=?
              AND h.branch='main' AND h.snapshot_id>0
            """;
    private final Connections connections;
    private final SourceCatalogDeployment deployment;
    private final JdbcPaimonRetainedPublications retained;

    public JdbcPaimonServingCatalog(DataSource db, SourceCatalogDeployment deployment) {
        this.connections = Objects.requireNonNull(db, "db")::getConnection;
        this.deployment = Objects.requireNonNull(deployment, "deployment");
        this.retained = new JdbcPaimonRetainedPublications(db);
    }

    @Override public Optional<Selected> select(SourceTableKey key, OptionalLong snapshot) {
        return read(key.tenant(), (c, catalog) -> {
            var id = activeTable(c, key);
            if (id.isEmpty()) return Optional.empty();
            var head = JdbcPaimonInitialSchemas.head(c, deployment, key.tenant(), id.orElseThrow(), false);
            var accepted = JdbcPaimonAcceptedRequests.requireSnapshot(c, head.root(), snapshot.orElse(head.snapshot()));
            JdbcPaimonInitialSchemas.requireAcceptedSeed(c, accepted, head.seed());
            return Optional.of(new Selected(accepted, head.seed(), catalog));
        });
    }

    private Optional<UUID> activeTable(Connection c, SourceTableKey key) throws SQLException {
        try (var sql = c.prepareStatement("SELECT h.table_uuid " + SOURCES
                + " AND h.schema_name=? AND h.table_name=? FOR SHARE OF h,n,t")) {
            bind(sql, key.tenant());
            sql.setString(5, key.table().schema());
            sql.setString(6, key.table().table());
            try (var rows = sql.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                UUID id = rows.getObject(1, UUID.class);
                if (rows.next()) throw new IllegalStateException("Ambiguous Paimon serving table");
                return Optional.of(id);
            }
        }
    }

    @Override public List<SchemaTableName> tables(String tenant) {
        return read(tenant, (c, catalog) -> {
            var tables = new ArrayList<SchemaTableName>();
            try (var sql = c.prepareStatement("SELECT h.schema_name,h.table_name " + SOURCES
                    + " ORDER BY h.schema_name,h.table_name")) {
                bind(sql, tenant);
                try (var rows = sql.executeQuery()) {
                    while (rows.next()) tables.add(new SchemaTableName(rows.getString(1), rows.getString(2)));
                }
            }
            return List.copyOf(tables);
        });
    }

    private void bind(java.sql.PreparedStatement sql, String tenant) throws SQLException {
        sql.setString(1, deployment.catalog());
        sql.setString(2, deployment.incarnation());
        sql.setLong(3, deployment.revision());
        sql.setString(4, tenant);
    }

    @FunctionalInterface private interface Connections {
        Connection open() throws SQLException;
    }

    @FunctionalInterface private interface Observation<T> {
        T read(Connection c, SourceCatalogDeclaration catalog) throws SQLException;
    }

    private <T> T read(String tenant, Observation<T> operation) {
        try (var c = connections.open()) {
            c.setAutoCommit(false);
            try {
                JdbcCatalogWriteGuard.requireCatalog(c, tenant, deployment);
                var catalog = JdbcCatalogWriteGuard.currentDeclaration(c, deployment);
                if (!"paimon".equals(catalog.provider())
                        || !"pangrova".equals(catalog.properties().get("metastore"))) {
                    throw new IllegalStateException("Paimon read requires the enrolled serving catalog");
                }
                var result = operation.read(c, catalog);
                c.commit();
                return result;
            } catch (RuntimeException | SQLException failure) {
                org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure(c, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot read the authoritative Paimon catalog", failure);
        }
    }

    private PaimonRetainedPublication scoped(PaimonRetainedPublication publication) {
        if (!deployment.equals(publication.root().deployment())) {
            throw new SecurityException("Paimon publication belongs to another deployment");
        }
        return publication;
    }

    @Override public void pin(PaimonRetainedPublication p, SnapshotPinOwner owner) {
        var root = scoped(p).root();
        var key = new SourceTableKey(root.tenant(), new SchemaTableName(root.schema(), root.table()));
        read(key.tenant(), (c, catalog) -> {
            if (!activeTable(c, key).equals(Optional.of(root.tableUuid()))) {
                throw new IllegalStateException("Paimon table changed before query admission");
            }
            JdbcPaimonRetainedPublications.pin(c, p, owner);
            return null;
        });
    }
    @Override public void validate(PaimonRetainedPublication p, SnapshotPinOwner owner) {
        retained.validate(scoped(p), owner);
    }
    @Override public void revoke(PaimonRetainedPublication p, SnapshotPinOwner owner) {
        retained.revoke(scoped(p), owner);
    }
    @Override public PaimonAcceptedRequest acceptedRequest(PaimonRetainedPublication p, SnapshotPinOwner owner) {
        return retained.acceptedRequest(scoped(p), owner);
    }
    @Override public List<CatalogObjectMembership.Receipt> members(PaimonRetainedPublication p,
            SnapshotPinOwner owner, long start, int limit) { return retained.members(scoped(p), owner, start, limit); }
    @Override public PaimonRetainedFileRead requireFile(PaimonRetainedPublication p, SnapshotPinOwner owner,
            PaimonRetainedFileRead.Candidate candidate) { return retained.requireFile(scoped(p), owner, candidate); }
}
