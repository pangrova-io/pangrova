package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogCommit;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

/** Rehydrate the original parent and sealed membership by the authorized, locked intent, never the REST caller. */
final class JdbcPaimonCatalogRequests {
    private JdbcPaimonCatalogRequests() {}

    static PaimonCatalogProposal resolve(Connection connection, WriteCommitEntry intent, PaimonCatalogCommit sdk)
            throws SQLException {
        if (!intent.commitFingerprint().equals(sdk.fingerprint())) throw invalid();
        var found = frozen(connection, intent).orElseThrow(JdbcPaimonCatalogRequests::invalid);
        var p = found.proposal();
        if (!p.tableUuid().equals(sdk.tableUuid()) || !p.branch().equals(sdk.branch())
                || !found.database().equals(sdk.database()) || !found.table().equals(sdk.table())
                || !p.requestDigest().equals(sdk.requestDigest())) throw invalid();
        return p;
    }

    record Frozen(PaimonCatalogProposal proposal, String database, String table) {}

    static Optional<Frozen> frozen(Connection connection, WriteCommitEntry intent) throws SQLException {
        try (var read = connection.prepareStatement("SELECT p.parent_revision,p.parent_snapshot,p.request_wire,"
                + "p.membership_digest,h.storage_namespace,h.table_root,p.table_uuid,p.branch,p.request_digest,"
                + "h.schema_name,h.table_name FROM paimon_catalog_preparations p "
                + "JOIN paimon_catalog_heads h USING(table_uuid,branch) JOIN paimon_catalog_membership_seals s "
                + "USING(fingerprint) WHERE p.fingerprint=? AND h.catalog_name=? AND h.tenant_id=?")) {
            read.setString(1, intent.commitFingerprint());
            read.setString(2, intent.catalogName());
            read.setString(3, intent.tenantId());
            try (var row = read.executeQuery()) {
                if (!row.next()) return Optional.empty();
                var p = new PaimonCatalogProposal(row.getObject("table_uuid", UUID.class), row.getString("branch"),
                        new CatalogObjectMembership.Scope(row.getString("storage_namespace"),
                                row.getString("table_root")),
                        row.getObject("parent_revision", UUID.class), row.getLong("parent_snapshot"),
                        intent.commitFingerprint(),
                        HexFormat.of().formatHex(row.getBytes("request_digest")), row.getBytes("request_wire"),
                        HexFormat.of().formatHex(row.getBytes("membership_digest")));
                return Optional.of(new Frozen(p, row.getString("schema_name"), row.getString("table_name")));
            }
        }
    }

    private static SecurityException invalid() {
        return new SecurityException("Paimon SDK callback does not match this execution's prepared catalog request");
    }
}
