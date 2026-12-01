package org.pangrova.persistence.catalog.postgresql.source;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.Root;

/** Immutable lookup inside an already-authorized transaction; grants no access to either readers or writers. */
final class JdbcPaimonAcceptedRequests {
    private JdbcPaimonAcceptedRequests() {}

    private static final String SELECTED = """
            SELECT h.*,p.reference_revision AS selected_revision,p.snapshot_id AS selected_snapshot,p.fingerprint,
                   a.request_digest,a.membership_digest,s.member_count
              FROM paimon_catalog_publications p
              JOIN paimon_catalog_heads h ON h.table_uuid=p.table_uuid AND h.branch=p.branch
              JOIN paimon_catalog_preparations a ON a.fingerprint=p.fingerprint
              JOIN paimon_catalog_membership_seals s ON s.fingerprint=p.fingerprint
              JOIN write_commit_receipts w ON w.commit_fingerprint=p.fingerprint
             WHERE p.table_uuid=? AND p.branch=? AND p.reference_revision=? AND p.snapshot_id=?
               AND w.state='COMMITTED' AND w.published_version=p.snapshot_id AND w.manifest_sha256=a.request_digest
               AND w.tenant_id=h.tenant_id AND w.catalog_name=h.catalog_name
               AND w.table_name=h.schema_name || '.' || h.table_name
               AND w.base_snapshot_id=CASE WHEN p.parent_snapshot=0 THEN -1 ELSE p.parent_snapshot END
               AND h.snapshot_id>=p.snapshot_id
            """;

    /** Resolve one exact historical snapshot within an already locked physical root; never select latest. */
    static PaimonRetainedPublication requireSnapshot(Connection c, Root root, long snapshot) throws SQLException {
        if (snapshot <= 0) throw new IllegalArgumentException("Paimon selected snapshot must be positive");
        try (var query = c.prepareStatement("""
                SELECT reference_revision FROM paimon_catalog_publications
                 WHERE table_uuid=? AND branch=? AND snapshot_id=? LIMIT 2
                """)) {
            query.setObject(1, root.tableUuid());
            query.setString(2, root.branch());
            query.setLong(3, snapshot);
            UUID revision;
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("No exact accepted Paimon snapshot");
                revision = rows.getObject("reference_revision", UUID.class);
                if (rows.next()) throw new IllegalStateException("Ambiguous accepted Paimon snapshot");
            }
            return requirePublication(c, root, revision, snapshot);
        }
    }

    static PaimonRetainedPublication requirePublication(Connection c, Root expected, UUID revision,
            long snapshot) throws SQLException {
        var publication = requirePublication(c, expected.tableUuid(), expected.branch(), revision, snapshot);
        if (!expected.equals(publication.root())) {
            throw new IllegalStateException("No exact accepted Paimon publication in this physical scope");
        }
        return publication;
    }

    static PaimonRetainedPublication requirePublication(Connection c, PaimonRetainedPublication.Reference expected)
            throws SQLException {
        var publication = requirePublication(c, expected.tableUuid(), expected.branch(),
                expected.revision(), expected.snapshot());
        if (!expected.equals(publication.reference())) {
            throw new IllegalStateException("No exact accepted Paimon publication in this physical scope");
        }
        return publication;
    }

    private static PaimonRetainedPublication requirePublication(Connection c, UUID tableUuid, String branch,
            UUID revision, long snapshot) throws SQLException {
        try (var query = c.prepareStatement(SELECTED)) {
            query.setObject(1, tableUuid);
            query.setString(2, branch);
            query.setObject(3, revision);
            query.setLong(4, snapshot);
            try (var row = query.executeQuery()) {
                if (!row.next()) {
                    throw new IllegalStateException("No exact accepted Paimon publication in this physical scope");
                }
                return new PaimonRetainedPublication(root(row), revision, snapshot, row.getString("fingerprint"),
                        HexFormat.of().formatHex(row.getBytes("request_digest")),
                        HexFormat.of().formatHex(row.getBytes("membership_digest")),
                        row.getLong("member_count"));
            }
        }
    }

    static Root root(ResultSet row) throws SQLException {
        var deployment = new SourceCatalogDeployment(row.getString("catalog_name"),
                row.getString("catalog_incarnation"), row.getLong("catalog_revision"));
        var scope = new CatalogObjectMembership.Scope(row.getString("storage_namespace"), row.getString("table_root"));
        return new Root(deployment, row.getString("tenant_id"), row.getObject("table_uuid", UUID.class),
                row.getString("branch"), row.getString("schema_name"), row.getString("table_name"), scope,
                row.getLong("schema_id"), row.getString("schema_fingerprint"));
    }


    static PaimonCatalogProposal original(Connection c, PaimonRetainedPublication proof) throws SQLException {
        try (var query = c.prepareStatement("SELECT parent_revision,parent_snapshot,request_wire "
                + "FROM paimon_catalog_preparations WHERE fingerprint=? AND table_uuid=? AND branch=?")) {
            var root = proof.root();
            query.setString(1, proof.fingerprint());
            query.setObject(2, root.tableUuid());
            query.setString(3, root.branch());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Paimon SDK receipt missing");
                var original = new PaimonCatalogProposal(root.tableUuid(), root.branch(), root.scope(),
                        row.getObject("parent_revision", UUID.class), row.getLong("parent_snapshot"),
                        proof.fingerprint(), proof.requestSha256(), row.getBytes("request_wire"),
                        proof.membershipSha256());
                if (original.parentSnapshot() + 1 != proof.snapshot()) {
                    throw new IllegalStateException("Paimon original differs from its accepted predecessor");
                }
                return original;
            }
        }
    }
    static List<CatalogObjectMembership.Receipt> members(Connection c, PaimonRetainedPublication expected,
            long start, int limit) throws SQLException {
        var result = new ArrayList<CatalogObjectMembership.Receipt>();
        try (var query = c.prepareStatement("SELECT ordinal,uri,object_version,bytes,sha256 "
                + "FROM paimon_catalog_members WHERE fingerprint=? AND ordinal>=? ORDER BY ordinal LIMIT ?")) {
            query.setString(1, expected.fingerprint());
            query.setLong(2, start);
            query.setInt(3, limit);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    if (rows.getLong("ordinal") != start + result.size()) {
                        throw new IllegalStateException("Paimon member ordinal changed");
                    }
                    result.add(new CatalogObjectMembership.Receipt(expected.root().scope().namespaceId(),
                            rows.getString("uri"), rows.getString("object_version"), rows.getLong("bytes"),
                            HexFormat.of().formatHex(rows.getBytes("sha256"))));
                }
            }
        }
        if (result.size() != Math.min(limit, expected.memberCount() - start)) {
            throw new IllegalStateException("Incomplete accepted Paimon membership");
        }
        return List.copyOf(result);
    }
}
