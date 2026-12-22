package org.pangrova.persistence.catalog.postgresql.source;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication.Root;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;

/** Immutable lookup inside an already-authorized transaction; grants no access to either readers or writers. */
final class JdbcPaimonAcceptedRequests {
    private JdbcPaimonAcceptedRequests() {}

    private static final String SELECTED = """
            SELECT * FROM paimon_accepted_publication_inventory
             WHERE table_uuid=? AND branch=? AND selected_revision=? AND selected_snapshot=?
            """;

    /** Resolve one exact historical snapshot within an already locked physical root; never select latest. */
    static PaimonRetainedPublication requireSnapshot(Connection c, Root root, long snapshot) throws SQLException {
        var publication = requireSnapshot(c, root.tableUuid(), root.branch(), snapshot);
        if (root.followsOriginal(publication.root())) {
            JdbcPaimonInitialSchemas.acceptedSeed(c, publication);
        } else if (!root.equals(publication.root())) {
            throw new IllegalStateException("No exact accepted Paimon snapshot in this physical scope");
        }
        return publication;
    }

    /** Exact original physical lookup used for terminal owner release, never a current-name selection. */
    static PaimonRetainedPublication requireSnapshot(Connection c, UUID tableUuid, String branch, long snapshot)
            throws SQLException {
        if (snapshot <= 0) throw new IllegalArgumentException("Paimon selected snapshot must be positive");
        try (var query = c.prepareStatement("""
                SELECT reference_revision FROM paimon_catalog_publications
                 WHERE table_uuid=? AND branch=? AND snapshot_id=? LIMIT 2
                """)) {
            query.setObject(1, tableUuid);
            query.setString(2, branch);
            query.setLong(3, snapshot);
            UUID revision;
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("No exact accepted Paimon snapshot");
                revision = rows.getObject("reference_revision", UUID.class);
                if (rows.next()) throw new IllegalStateException("Ambiguous accepted Paimon snapshot");
            }
            return requirePublication(c, tableUuid, branch, revision, snapshot);
        }
    }

    /** Resolve the unique accepted revision through the existing indexed publication relation. */
    static PaimonRetainedPublication requireRevision(Connection c, Root expected, UUID revision) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT snapshot_id FROM paimon_catalog_publications
                 WHERE table_uuid=? AND branch=? AND reference_revision=?
                """)) {
            query.setObject(1, expected.tableUuid());
            query.setString(2, expected.branch());
            query.setObject(3, revision);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("No exact accepted Paimon revision");
                long snapshot = rows.getLong(1);
                if (rows.next()) throw new IllegalStateException("Ambiguous accepted Paimon revision");
                return requirePublication(c, expected, revision, snapshot);
            }
        }
    }

    static PaimonRetainedPublication appendParent(Connection c, Root target, UUID revision, long snapshot)
            throws SQLException {
        var parent = requireSnapshot(c, target, snapshot);
        if (!revision.equals(parent.revision())) {
            throw new IllegalStateException("Paimon append differs from its original accepted revision");
        }
        if (!target.equals(parent.root())) {
            JdbcPaimonInitialSchemas.require(c, target);
        }
        return parent;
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
                var proof = publication(row);
                if (row.next()) throw new IllegalStateException("Ambiguous accepted Paimon publication");
                return proof;
            }
        }
    }

    /** Walk only the accepted inventory anchored by the caller's already revalidated upper publication. */
    static List<PaimonRetainedPublication> historyPage(Connection c, PaimonRetainedPublication upper,
            long after, int limit) throws SQLException {
        if (after < 0 || after > upper.snapshot() || limit < 1
                || limit > org.pangrova.protocol.catalog.PaimonServingCatalog.MAX_HISTORY_PAGE) {
            throw new IllegalArgumentException("Invalid Paimon retained history page");
        }
        if (after == upper.snapshot()) return List.of();
        var expected = Math.min(limit, upper.snapshot() - after);
        var page = new ArrayList<PaimonRetainedPublication>();
        try (var query = c.prepareStatement("""
                SELECT * FROM paimon_accepted_publication_inventory
                 WHERE table_uuid=? AND branch=? AND selected_snapshot>? AND selected_snapshot<=?
                 ORDER BY selected_snapshot LIMIT ?
                """)) {
            query.setObject(1, upper.root().tableUuid());
            query.setString(2, upper.root().branch());
            query.setLong(3, after);
            query.setLong(4, upper.snapshot());
            query.setInt(5, (int) expected);
            try (var rows = query.executeQuery()) {
                while (rows.next()) page.add(publication(rows));
            }
        }
        return requireHistoryPage(upper, after, (int) expected, page);
    }

    static List<PaimonRetainedPublication> requireHistoryPage(PaimonRetainedPublication upper, long after,
            int expected, List<PaimonRetainedPublication> page) {
        if (page.size() != expected) throw new IllegalStateException("Incomplete accepted Paimon snapshot history");
        for (int index = 0; index < page.size(); index++) {
            var selected = page.get(index);
            if ((!selected.root().equals(upper.root()) && !upper.root().followsOriginal(selected.root()))
                    || (index > 0 && page.get(index - 1).root().schemaId() > selected.root().schemaId())
                    || selected.snapshot() != after + index + 1
                    || (selected.snapshot() == upper.snapshot() && !selected.equals(upper))) {
                throw new IllegalStateException("Paimon history differs from its exact publication boundary");
            }
        }
        return List.copyOf(page);
    }

    private static PaimonRetainedPublication publication(ResultSet row) throws SQLException {
        return new PaimonRetainedPublication(root(row), row.getObject("selected_revision", UUID.class),
                row.getLong("selected_snapshot"), row.getString("fingerprint"),
                HexFormat.of().formatHex(row.getBytes("request_digest")),
                HexFormat.of().formatHex(row.getBytes("membership_digest")), row.getLong("member_count"));
    }

    static Root root(ResultSet row) throws SQLException {
        var deployment = new SourceCatalogDeployment(row.getString("catalog_name"),
                row.getString("catalog_incarnation"), row.getLong("catalog_revision"));
        var scope = new CatalogObjectMembership.Scope(row.getString("storage_namespace"), row.getString("table_root"));
        return new Root(deployment, row.getString("tenant_id"), row.getObject("table_uuid", UUID.class),
                row.getString("branch"), row.getString("schema_name"), row.getString("table_name"), scope,
                row.getLong("schema_id"), row.getString("schema_fingerprint"));
    }


    /** Restore the typed owner only through the accepted inventory projection, never through owner identity alone. */
    static PaimonAcceptedRequest accepted(Connection c, PaimonRetainedPublication proof) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT o.write_fingerprint IS NOT NULL AS ordinary,
                       o.compaction_fingerprint IS NOT NULL AS compact
                  FROM paimon_accepted_publication_inventory p JOIN paimon_catalog_owners o
                    ON o.fingerprint=p.fingerprint
                 WHERE p.fingerprint=? AND p.table_uuid=? AND p.branch=?
                   AND p.selected_revision=? AND p.selected_snapshot=?
                   AND p.request_digest=? AND p.membership_digest=? AND p.member_count=?
                """)) {
            query.setString(1, proof.fingerprint());
            query.setObject(2, proof.root().tableUuid());
            query.setString(3, proof.root().branch());
            query.setObject(4, proof.revision());
            query.setLong(5, proof.snapshot());
            query.setBytes(6, HexFormat.of().parseHex(proof.requestSha256()));
            query.setBytes(7, HexFormat.of().parseHex(proof.membershipSha256()));
            query.setLong(8, proof.memberCount());
            try (var row = query.executeQuery()) {
                if (!row.next() || row.getBoolean("ordinary") == row.getBoolean("compact")) {
                    throw new IllegalStateException("No typed accepted Paimon publication owner");
                }
                var kind = row.getBoolean("ordinary") ? PaimonAcceptedRequestKind.APPEND
                        : PaimonAcceptedRequestKind.COMPACT;
                return new PaimonAcceptedRequest(proof, original(c, proof), kind);
            }
        }
    }

    private static PaimonCatalogProposal original(Connection c, PaimonRetainedPublication proof) throws SQLException {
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
                    result.add(member(expected, rows));
                }
            }
        }
        if (result.size() != Math.min(limit, expected.memberCount() - start)) {
            throw new IllegalStateException("Incomplete accepted Paimon membership");
        }
        return List.copyOf(result);
    }

    /** Uses the existing canonical-key index only to narrow candidates; the original URI must still match. */
    static Optional<CatalogObjectMembership.Receipt> memberByUri(Connection c, PaimonRetainedPublication expected,
            String uri) throws SQLException {
        return locatedMember(c, expected, uri).map(LocatedMember::receipt);
    }

    static List<CatalogObjectMembership.Receipt> memberWindow(Connection c, PaimonRetainedPublication expected,
            String uri, int pageSize) throws SQLException {
        var selected = locatedMember(c, expected, uri);
        if (selected.isEmpty()) return List.of();
        var exact = selected.orElseThrow();
        long start = exact.ordinal() - exact.ordinal() % pageSize;
        var page = members(c, expected, start, pageSize);
        if (!page.get(Math.toIntExact(exact.ordinal() - start)).equals(exact.receipt())) {
            throw new IllegalStateException("Paimon member window differs from its original point receipt");
        }
        return page;
    }

    private record LocatedMember(long ordinal, CatalogObjectMembership.Receipt receipt) {}

    private static Optional<LocatedMember> locatedMember(Connection c, PaimonRetainedPublication expected,
            String uri) throws SQLException {
        var root = expected.root().scope().tableRoot();
        var scheme = java.net.URI.create(root).getScheme();
        if (!uri.equals(org.pangrova.common.file.StorageObjectScope.object(scheme, root, uri))) {
            throw new IllegalArgumentException("Expected a canonical key inside the original Paimon table");
        }
        try (var query = c.prepareStatement("""
                SELECT ordinal,uri,object_version,bytes,sha256 FROM paimon_catalog_members
                WHERE fingerprint=? AND md5(uri)=md5(?) AND uri=? LIMIT 2
                """)) {
            query.setString(1, expected.fingerprint());
            query.setString(2, uri);
            query.setString(3, uri);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                long ordinal = rows.getLong("ordinal");
                var exact = member(expected, rows);
                if (ordinal < 0 || ordinal >= expected.memberCount() || !exact.uri().equals(uri) || rows.next()) {
                    throw new IllegalStateException("Original Paimon member key has conflicting immutable receipts");
                }
                return Optional.of(new LocatedMember(ordinal, exact));
            }
        }
    }

    /** Bounded sparse ordinal lookup for the already admitted immutable SDK-selected cohort. */
    static Map<Long, CatalogObjectMembership.Receipt> selectedMembers(Connection c,
            PaimonRetainedPublication expected, Set<Long> ordinals) throws SQLException {
        if (ordinals.isEmpty() || ordinals.size() > PaimonRetainedFileRead.MAX_BATCH) {
            throw new IllegalArgumentException("Paimon selected membership must be a bounded ordinal cohort");
        }
        var result = new HashMap<Long, CatalogObjectMembership.Receipt>();
        var requested = c.createArrayOf("int8", ordinals.toArray(Long[]::new));
        try (var query = c.prepareStatement("""
                SELECT ordinal,uri,object_version,bytes,sha256 FROM paimon_catalog_members
                WHERE fingerprint=? AND ordinal=ANY(?)
                """)) {
            query.setString(1, expected.fingerprint());
            query.setArray(2, requested);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    long ordinal = rows.getLong("ordinal");
                    if (!ordinals.contains(ordinal) || result.putIfAbsent(ordinal, member(expected, rows)) != null) {
                        throw new IllegalStateException("Paimon selected membership differs from requested ordinals");
                    }
                }
            }
        } finally {
            requested.free();
        }
        if (result.size() != ordinals.size()) {
            throw new IllegalStateException("Incomplete selected accepted Paimon membership");
        }
        return Map.copyOf(result);
    }

    private static CatalogObjectMembership.Receipt member(PaimonRetainedPublication expected, ResultSet row)
            throws SQLException {
        return new CatalogObjectMembership.Receipt(expected.root().scope().namespaceId(), row.getString("uri"),
                row.getString("object_version"), row.getLong("bytes"),
                HexFormat.of().formatHex(row.getBytes("sha256")));
    }
}
