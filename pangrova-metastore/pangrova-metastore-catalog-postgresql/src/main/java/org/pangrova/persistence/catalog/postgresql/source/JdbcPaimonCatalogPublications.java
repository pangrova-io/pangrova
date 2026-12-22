package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonStagedObject;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

/**
 * Transaction-local persistence of the immutable accepted Paimon successor and its catalog head.
 * The calling catalog authority owns all admission, exact parent, SDK, closure and lifetime checks.
 * It also writes the operation terminal receipt in the same transaction. This component does not
 * open, commit, or authorize transactions, issue storage grants, or reclaim any physical object.
 */
final class JdbcPaimonCatalogPublications {
    private JdbcPaimonCatalogPublications() {}

    static boolean accepted(Connection c, PaimonCatalogProposal p) throws SQLException {
        try (var read = c.prepareStatement("SELECT 1 FROM paimon_catalog_publications WHERE fingerprint=?")) {
            read.setString(1, p.fingerprint());
            try (var row = read.executeQuery()) {
                return row.next();
            }
        }
    }

    /**
     * Persist a successor after the authorized caller has locked the exact current head and verified
     * its existing sealed preparation. The caller must record its terminal receipt before committing.
     */
    static void insertSuccessor(Connection connection, PaimonCatalogProposal p, long snapshot)
            throws SQLException {
        insertSuccessorReturningRevision(connection, p, snapshot);
    }

    static UUID insertSuccessorReturningRevision(Connection connection, PaimonCatalogProposal p, long snapshot)
            throws SQLException {
        if (connection.getAutoCommit()) {
            throw new IllegalStateException("Paimon successor requires the existing publication transaction");
        }
        UUID next = UUID.randomUUID();
        try (var insert = connection.prepareStatement("INSERT INTO paimon_catalog_publications "
                + "(fingerprint,table_uuid,branch,parent_revision,parent_snapshot,reference_revision,snapshot_id) "
                + "VALUES(?,?,?,?,?,?,?)"); var head = connection.prepareStatement("UPDATE paimon_catalog_heads "
                    + "SET reference_revision=?,accepted_revision=?,snapshot_id=? WHERE table_uuid=? AND branch=? "
                    + "AND reference_revision=? AND snapshot_id=?")) {
            insert.setString(1, p.fingerprint());
            insert.setObject(2, p.tableUuid());
            insert.setString(3, p.branch());
            insert.setObject(4, p.parentRevision());
            insert.setLong(5, p.parentSnapshot());
            insert.setObject(6, next);
            insert.setLong(7, snapshot);
            insert.executeUpdate();
            head.setObject(1, next);
            head.setObject(2, next);
            head.setLong(3, snapshot);
            head.setObject(4, p.tableUuid());
            head.setString(5, p.branch());
            head.setObject(6, p.parentRevision());
            head.setLong(7, p.parentSnapshot());
            if (head.executeUpdate() != 1) throw new IllegalStateException("Stale Paimon catalog head");
        }
        return next;
    }

    /** Restore the accepted result after the authorized caller has checked its original operation receipt. */
    static PaimonRetainedPublication requireAccepted(Connection c, PaimonStagedObject.Plan plan)
            throws SQLException {
        try (var read = c.prepareStatement("SELECT reference_revision,snapshot_id FROM paimon_catalog_publications "
                + "WHERE fingerprint=?")) {
            read.setString(1, plan.fingerprint());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Paimon accepted publication is missing");
                return JdbcPaimonAcceptedRequests.requirePublication(c, plan.root(),
                        row.getObject("reference_revision", UUID.class), row.getLong("snapshot_id"));
            }
        }
    }
}
