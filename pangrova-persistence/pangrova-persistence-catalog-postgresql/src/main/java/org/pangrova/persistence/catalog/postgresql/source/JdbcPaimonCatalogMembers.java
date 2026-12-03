package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.Iterator;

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
