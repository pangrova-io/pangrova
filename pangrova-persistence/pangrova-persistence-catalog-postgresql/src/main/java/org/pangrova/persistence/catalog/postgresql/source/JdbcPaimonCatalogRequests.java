package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogCommit;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.UUID;

/** Rehydrate the original parent and sealed membership by the authorized, locked intent, never the REST caller. */
final class JdbcPaimonCatalogRequests {
    private JdbcPaimonCatalogRequests() {}

    static PaimonCatalogProposal resolve(Connection connection, WriteCommitEntry intent, PaimonCatalogCommit sdk)
            throws SQLException {
        if (!intent.commitFingerprint().equals(sdk.fingerprint())) throw invalid();
        try (var read = connection.prepareStatement("SELECT p.parent_revision,p.parent_snapshot,p.request_wire,"
                + "p.membership_digest,h.storage_namespace,h.table_root "
                + "FROM paimon_catalog_preparations p JOIN paimon_catalog_heads h USING(table_uuid,branch) "
                + "JOIN paimon_catalog_membership_seals s USING(fingerprint) "
                + "WHERE p.fingerprint=? AND p.table_uuid=? AND p.branch=? AND p.request_digest=? "
                + "AND h.schema_name=? AND h.table_name=? AND h.catalog_name=? AND h.tenant_id=?")) {
            read.setString(1, intent.commitFingerprint());
            read.setObject(2, sdk.tableUuid());
            read.setString(3, sdk.branch());
            read.setBytes(4, HexFormat.of().parseHex(sdk.requestDigest()));
            read.setString(5, sdk.database());
            read.setString(6, sdk.table());
            read.setString(7, intent.catalogName());
            read.setString(8, intent.tenantId());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw invalid();
                return new PaimonCatalogProposal(sdk.tableUuid(), sdk.branch(),
                        new CatalogObjectMembership.Scope(row.getString(5), row.getString(6)),
                        row.getObject(1, UUID.class), row.getLong(2), intent.commitFingerprint(),
                        sdk.requestDigest(), row.getBytes(3), HexFormat.of().formatHex(row.getBytes(4)));
            }
        }
    }

    private static SecurityException invalid() {
        return new SecurityException("Paimon SDK callback does not match this execution's prepared catalog request");
    }
}
