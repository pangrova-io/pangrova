package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.IcebergCompactionAdmission;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.OffsetDateTime;

/** Transaction-local durable original maintenance input, not a separate logical commit journal. */
final class JdbcIcebergCompactionAdmissions {
    private JdbcIcebergCompactionAdmissions() {}

    static IcebergCompactionAdmission.Recorded record(Connection c, IcebergCompactionAdmission admission)
            throws SQLException {
        var recorded = record(c, admission.reference());
        return new IcebergCompactionAdmission.Recorded(admission, recorded.admittedAt());
    }

    static IcebergCompactionAdmission.RecordedReference record(Connection c,
            IcebergCompactionAdmission.Reference admission) throws SQLException {
        if (c.getAutoCommit()) {
            throw new IllegalArgumentException("Iceberg compaction admission requires its catalog transaction");
        }
        String fingerprint = admission.plan().fingerprint();
        try (var insert = c.prepareStatement("""
                INSERT INTO iceberg_compaction_admissions
                (fingerprint,run_id,parent_fingerprint,actor,lease_holder,lease_epoch,version_before)
                VALUES(?,?,?,?,?,?,?) ON CONFLICT(run_id) DO NOTHING
                """)) {
            bind(insert, fingerprint, admission);
            insert.executeUpdate();
        }
        return readRecorded(c, admission, fingerprint);
    }

    /** A Worker can only reopen the existing immutable run admission; never insert a replacement. */
    static IcebergCompactionAdmission.RecordedReference reopen(Connection c,
            IcebergCompactionAdmission.Reference admission) throws SQLException {
        if (c.getAutoCommit()) {
            throw new IllegalArgumentException("Original Iceberg admission requires its catalog transaction");
        }
        return readRecorded(c, admission, admission.plan().fingerprint());
    }

    /** Read only: a projected Worker group must retain the same original admission timestamp. */
    static void requireRecorded(Connection c, IcebergCompactionAdmission.RecordedReference original)
            throws SQLException {
        if (c.getAutoCommit() || !readRecorded(c, original.admission(), original.admission().plan().fingerprint())
                .equals(original)) {
            throw new IllegalStateException("Original Iceberg compaction admission differs on projection");
        }
    }

    private static IcebergCompactionAdmission.RecordedReference readRecorded(Connection c,
            IcebergCompactionAdmission.Reference admission, String fingerprint) throws SQLException {
        // Reopen only the same input. An original run can never be reused for a different observed parent.
        try (var read = c.prepareStatement("""
                SELECT admitted_at FROM iceberg_compaction_admissions
                WHERE fingerprint=? AND run_id=? AND parent_fingerprint=? AND actor=?
                  AND lease_holder=? AND lease_epoch=? AND version_before=?
                """)) {
            bind(read, fingerprint, admission);
            try (var rows = read.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalStateException("Original Iceberg compaction admission differs");
                }
                return new IcebergCompactionAdmission.RecordedReference(admission,
                        rows.getObject(1, OffsetDateTime.class).toInstant());
            }
        }
    }

    private static void bind(PreparedStatement statement, String fingerprint,
            IcebergCompactionAdmission.Reference admission) throws SQLException {
        var run = admission.run();
        statement.setString(1, fingerprint);
        statement.setObject(2, run.runId());
        statement.setString(3, admission.parent().plan().fingerprint());
        statement.setString(4, admission.principal());
        statement.setString(5, run.holder());
        statement.setLong(6, run.epoch());
        statement.setString(7, run.versionBefore());
    }
}
