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
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.PaimonServingCatalog;

/** Same-transaction authoritative Paimon source and deployment selection, shared by read and maintenance ports. */
final class JdbcPaimonCatalogSelection {
    private static final String SOURCE_BASE = """
            FROM paimon_catalog_heads h JOIN table_control_name_reservation n
              ON n.catalog_name=h.catalog_name AND n.schema_name=h.schema_name AND n.table_name=h.table_name
            JOIN table_control_registry t ON t.table_id=n.table_id AND t.format='PAIMON'
              AND (t.catalog_name,t.schema_name,t.table_name)=(h.catalog_name,h.schema_name,h.table_name)
              AND t.state='ACTIVE' AND t.ownership_mode='MANAGED' AND t.format_table_uuid=h.table_uuid::text
              AND t.format_location=h.table_root AND t.catalog_incarnation_id=h.catalog_incarnation
              AND t.catalog_revision=h.catalog_revision
            JOIN catalog_definitions d ON d.name=h.catalog_name AND d.deployment_use='SERVING'
            WHERE h.catalog_name=? AND h.catalog_incarnation=? AND h.catalog_revision=? AND h.tenant_id=?
              AND h.branch='main'
            """;
    private static final String SOURCES = SOURCE_BASE + " AND h.snapshot_id>0";

    private final Connections connections;
    private final SourceCatalogDeployment deployment;

    JdbcPaimonCatalogSelection(DataSource db, SourceCatalogDeployment deployment) {
        this.connections = Objects.requireNonNull(db, "db")::getConnection;
        this.deployment = Objects.requireNonNull(deployment, "deployment");
    }

    Optional<PaimonServingCatalog.Selected> select(Connection c, SourceTableKey key, OptionalLong snapshot,
            SourceCatalogDeclaration catalog) throws SQLException {
        var id = activeTable(c, key);
        if (id.isEmpty()) return Optional.empty();
        var head = JdbcPaimonInitialSchemas.head(c, deployment, key.tenant(), id.orElseThrow(), false);
        var accepted = JdbcPaimonAcceptedRequests.requireSnapshot(c, head.root(), snapshot.orElse(head.snapshot()));
        if (snapshot.isEmpty() && !head.revision().equals(accepted.revision())) {
            throw new IllegalStateException("Paimon current accepted publication differs from the locked head");
        }
        var seed = JdbcPaimonInitialSchemas.acceptedSeed(c, accepted);
        if (head.snapshot() == accepted.snapshot() && head.root().followsOriginal(accepted.root())) {
            if (!head.revision().equals(accepted.revision())) {
                throw new IllegalStateException("Paimon schema declaration differs from its original revision");
            }
            if (snapshot.isEmpty()) {
                return Optional.of(new PaimonServingCatalog.Selected(
                        accepted, seed, catalog, Optional.of(head.seed())));
            }
        } else if (head.snapshot() == accepted.snapshot() && !head.seed().equals(seed)) {
            throw new IllegalStateException("Paimon current SDK declaration differs from the locked head");
        }
        return Optional.of(new PaimonServingCatalog.Selected(accepted, seed, catalog));
    }

    Optional<PaimonServingCatalog.Initial> initial(Connection c, SourceTableKey key,
            SourceCatalogDeclaration catalog) throws SQLException {
        var id = tableId(c, key, SOURCE_BASE + " AND h.snapshot_id=0");
        if (id.isEmpty()) return Optional.empty();
        var head = JdbcPaimonInitialSchemas.head(c, deployment, key.tenant(), id.orElseThrow(), false);
        if (head.snapshot() != 0) {
            throw new IllegalStateException("Paimon initial head changed during selection");
        }
        return Optional.of(new PaimonServingCatalog.Initial(head.root(), head.revision(), head.seed(), catalog));
    }

    Optional<PaimonServingCatalog.Initial> initialForRead(Connection c, SourceTableKey key,
            SourceCatalogDeclaration catalog, PaimonServingCatalog.Initial observed) throws SQLException {
        var id = tableId(c, key, SOURCE_BASE);
        if (id.isEmpty() || !id.orElseThrow().equals(observed.root().tableUuid())) return Optional.empty();
        var head = JdbcPaimonInitialSchemas.head(c, deployment, key.tenant(), id.orElseThrow(), false);
        if (!head.root().equals(observed.root()) || !head.seed().equals(observed.seed())
                || !catalog.equals(observed.declaration())) return Optional.empty();
        if (head.snapshot() == 0) {
            return head.revision().equals(observed.revision()) ? Optional.of(observed) : Optional.empty();
        }
        // The immutable accepted first SDK publication preserves the original
        // snapshot-zero parent revision even after the live pointer has advanced.
        // It does not grant another write, a new snapshot or an object owner.
        var first = JdbcPaimonAcceptedRequests.requireSnapshot(c, head.root(), 1);
        JdbcPaimonInitialSchemas.requireAcceptedSeed(c, first, head.seed());
        var accepted = JdbcPaimonAcceptedRequests.accepted(c, first);
        if (accepted.kind() != org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind.APPEND
                || accepted.original().parentSnapshot() != 0
                || !accepted.original().parentRevision().equals(observed.revision())) return Optional.empty();
        return Optional.of(observed);
    }

    Optional<UUID> activeTable(Connection c, SourceTableKey key) throws SQLException {
        return tableId(c, key, SOURCES);
    }

    private Optional<UUID> tableId(Connection c, SourceTableKey key, String source) throws SQLException {
        try (var sql = c.prepareStatement("SELECT h.table_uuid " + source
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

    List<SchemaTableName> tables(String tenant) {
        return read(tenant, (c, catalog) -> {
            var tables = new ArrayList<SchemaTableName>();
            try (var sql = c.prepareStatement("SELECT h.schema_name,h.table_name " + SOURCE_BASE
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

    @FunctionalInterface interface Observation<T> {
        T read(Connection c, SourceCatalogDeclaration catalog) throws SQLException;
    }

    <T> T read(String tenant, Observation<T> operation) {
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
}
