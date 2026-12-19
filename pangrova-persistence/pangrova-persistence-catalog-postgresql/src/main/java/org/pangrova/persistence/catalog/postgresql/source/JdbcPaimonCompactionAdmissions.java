package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.PaimonCompactionAuthority.Admission;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority.Recorded;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.OffsetDateTime;

/** Records or reopens immutable original input in the caller's catalog transaction. */
final class JdbcPaimonCompactionAdmissions {
    private JdbcPaimonCompactionAdmissions() {}

    static Recorded record(Connection c, Admission admission) throws SQLException {
        if (c.getAutoCommit()) {
            throw new IllegalArgumentException("Paimon compaction admission requires its catalog transaction");
        }
        try (var insert = c.prepareStatement("""
                INSERT INTO paimon_compaction_admissions
                (fingerprint,run_id,parent_fingerprint,actor,lease_holder,lease_epoch,version_before)
                VALUES(?,?,?,?,?,?,?) ON CONFLICT(run_id) DO NOTHING
                """)) {
            bind(insert, admission);
            insert.executeUpdate();
        }
        return reopen(c, admission);
    }

    static Recorded reopen(Connection c, Admission admission) throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT a.admitted_at FROM paimon_compaction_admissions a
                JOIN paimon_catalog_owners o ON o.fingerprint=a.fingerprint AND o.compaction_fingerprint=a.fingerprint
                WHERE a.fingerprint=? AND a.run_id=? AND a.parent_fingerprint=? AND a.actor=?
                  AND a.lease_holder=? AND a.lease_epoch=? AND a.version_before=?
                """)) {
            bind(read, admission);
            try (var rows = read.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalStateException("Original Paimon compaction admission differs or is absent");
                }
                return new Recorded(admission, rows.getObject(1, OffsetDateTime.class).toInstant());
            }
        }
    }

    private static void bind(PreparedStatement statement, Admission admission) throws SQLException {
        var run = admission.run();
        statement.setString(1, admission.fingerprint());
        statement.setObject(2, run.runId());
        statement.setString(3, admission.publication().fingerprint());
        statement.setString(4, admission.principal());
        statement.setString(5, run.holder());
        statement.setLong(6, run.epoch());
        statement.setString(7, run.versionBefore());
    }
}
