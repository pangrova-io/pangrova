package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.NoSuchElementException;

/** Ordered, batched exact-version persistence. No bucket names, storage credentials, SDK or network I/O. */
final class JdbcPaimonCatalogMembers {
    private static final int BATCH = 256;
    private static final int MAX_MEMBERS = 1_048_576;

    private JdbcPaimonCatalogMembers() {}

    static void verify(PaimonCatalogProposal proposal, Iterator<CatalogObjectMembership.Receipt> rows) {
        var retained = CatalogObjectMembership.retained(proposal.scope(), bounded(rows)).digest(proposal.scope());
        if (!proposal.membershipDigest().equals(retained)) {
            throw new IllegalArgumentException("Retained Paimon membership differs from the sealed SDK closure");
        }
    }

    /**
     * Independently reopens a durable sealed membership in bounded JDBC pages.
     * Only the exact stored count, ordered rows and canonical digest confirm it.
     */
    static void verifyStored(Connection connection, PaimonCatalogProposal proposal, long expectedCount)
            throws SQLException {
        if (connection.getAutoCommit() || expectedCount <= 0 || expectedCount > MAX_MEMBERS) {
            throw new IllegalArgumentException("Paimon membership confirmation requires a bounded transaction");
        }
        if (sealedCount(connection, proposal) != expectedCount) {
            throw new IllegalStateException("Stored Paimon membership count differs from its original closure");
        }
        var scope = proposal.scope();
        CatalogObjectMembership stored;
        try (var read = connection.prepareStatement("""
                SELECT ordinal,uri,object_version,bytes,sha256 FROM paimon_catalog_members
                WHERE fingerprint=? ORDER BY ordinal LIMIT ?
                """, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
            read.setString(1, proposal.fingerprint());
            read.setInt(2, MAX_MEMBERS + 1);
            read.setFetchSize(BATCH);
            try (var rows = read.executeQuery()) {
                stored = CatalogObjectMembership.retained(scope, bounded(new StoredRows(rows, scope)));
            }
        }
        if (stored.objectCount(scope) != expectedCount || !proposal.membershipDigest().equals(stored.digest(scope))) {
            throw new IllegalStateException("Stored Paimon membership differs from its exact sealed closure");
        }
    }

    static long sealedCount(Connection connection, PaimonCatalogProposal proposal) throws SQLException {
        try (var seal = connection.prepareStatement(
                "SELECT member_count FROM paimon_catalog_membership_seals WHERE fingerprint=?")) {
            seal.setString(1, proposal.fingerprint());
            try (var rows = seal.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Original Paimon membership is not sealed");
                long count = rows.getLong(1);
                if (count <= 0 || count > MAX_MEMBERS) {
                    throw new IllegalStateException("Stored Paimon membership exceeds its admitted bounds");
                }
                return count;
            }
        }
    }

    private static final class StoredRows implements Iterator<CatalogObjectMembership.Receipt> {
        private final ResultSet rows;
        private final CatalogObjectMembership.Scope scope;
        private long ordinal;
        private boolean loaded;
        private boolean available;

        StoredRows(ResultSet rows, CatalogObjectMembership.Scope scope) {
            this.rows = rows;
            this.scope = scope;
        }

        @Override public boolean hasNext() {
            if (!loaded) {
                try {
                    available = rows.next();
                    loaded = true;
                } catch (SQLException failure) {
                    throw new IllegalStateException("Cannot stream retained Paimon membership", failure);
                }
            }
            return available;
        }

        @Override public CatalogObjectMembership.Receipt next() {
            if (!hasNext()) throw new NoSuchElementException();
            loaded = false;
            try {
                if (rows.getLong("ordinal") != ordinal++) {
                    throw new IllegalStateException("Stored Paimon membership has a discontinuous ordinal");
                }
                return new CatalogObjectMembership.Receipt(scope.namespaceId(), rows.getString("uri"),
                        rows.getString("object_version"), rows.getLong("bytes"),
                        HexFormat.of().formatHex(rows.getBytes("sha256")));
            } catch (SQLException failure) {
                throw new IllegalStateException("Cannot read retained Paimon membership", failure);
            }
        }
    }

    private static Iterator<CatalogObjectMembership.Receipt> bounded(Iterator<CatalogObjectMembership.Receipt> rows) {
        return new Iterator<>() {
            private int count;

            @Override public boolean hasNext() { return rows.hasNext(); }
            @Override public CatalogObjectMembership.Receipt next() {
                if (count >= MAX_MEMBERS) throw new IllegalArgumentException("Paimon catalog member limit exceeded");
                count++;
                return rows.next();
            }
        };
    }

    static void retain(Connection connection, PaimonCatalogProposal proposal,
            Iterator<CatalogObjectMembership.Receipt> rows) throws SQLException {
        try (var insert = connection.prepareStatement("INSERT INTO paimon_catalog_members "
                + "(fingerprint,ordinal,uri,object_version,bytes,sha256) VALUES(?,?,?,?,?,?)")) {
            var input = bounded(rows);
            var cursor = new Iterator<CatalogObjectMembership.Receipt>() {
                private long count;
                @Override public boolean hasNext() { return input.hasNext(); }
                @Override public CatalogObjectMembership.Receipt next() {
                    var row = input.next();
                    try {
                        var pack = PackRegistration.fromUri(row.uri(), row.version(),
                                uri -> StorageObjectScope.canonical("s3", uri));
                        if (pack.isPresent()) {
                            JdbcObjectVersionCustodyFence.requireExtentPackAvailable(connection, java.util.List.of(
                                    pack.orElseThrow()));
                        }
                        insert.setString(1, proposal.fingerprint());
                        insert.setLong(2, count++);
                        insert.setString(3, row.uri());
                        insert.setString(4, row.version());
                        insert.setLong(5, row.bytes());
                        insert.setBytes(6, HexFormat.of().parseHex(row.sha256()));
                        insert.addBatch();
                        if (count % BATCH == 0) insert.executeBatch();
                    } catch (SQLException failure) {
                        throw new IllegalStateException("Failed to retain exact Paimon closure", failure);
                    }
                    return row;
                }
            };
            String retained = CatalogObjectMembership.retained(proposal.scope(), cursor).digest(proposal.scope());
            if (cursor.count == 0 || !proposal.membershipDigest().equals(retained)) {
                throw new IllegalArgumentException("Retained Paimon membership differs from the sealed SDK closure");
            }
            insert.executeBatch();
            try (var seal = connection.prepareStatement("INSERT INTO paimon_catalog_membership_seals VALUES(?,?)")) {
                seal.setString(1, proposal.fingerprint());
                seal.setLong(2, cursor.count);
                seal.executeUpdate();
            }
        }
    }
}
