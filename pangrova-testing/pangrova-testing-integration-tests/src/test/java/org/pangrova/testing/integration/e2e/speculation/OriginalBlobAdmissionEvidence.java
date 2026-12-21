package org.pangrova.testing.integration.e2e.speculation;

import javax.sql.DataSource;
import java.sql.SQLException;

/** Observes the admitted bytes in the disposable fixture before terminal journal compaction. */
record OriginalBlobAdmissionEvidence(byte[] writeOutputBinding, byte[] authorizationScope) {
    static void install(DataSource database) throws SQLException {
        try (var connection = database.getConnection(); var statement = connection.createStatement()) {
            connection.setAutoCommit(false);
            statement.execute("""
                    CREATE TABLE fixture_blob_admissions (
                        query_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL,
                        binding BYTEA NOT NULL, scope BYTEA NOT NULL)
                    """);
            statement.execute("""
                    CREATE FUNCTION fixture_record_blob_admission() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        INSERT INTO fixture_blob_admissions VALUES (
                            NEW.query_id, NEW.commit_fingerprint, NEW.write_output_binding,
                            NEW.deferred_authorization_scope);
                        RETURN NULL;
                    END $$
                    """);
            statement.execute("""
                    CREATE TRIGGER fixture_blob_admission AFTER INSERT ON write_commit_journal
                    FOR EACH ROW WHEN (NEW.catalog_name IN ('blob_qualification', 'lance_physical', 'lance_frozen_stage'))
                    EXECUTE FUNCTION fixture_record_blob_admission()
                    """);
            connection.commit();
        }
    }

    static OriginalBlobAdmissionEvidence read(DataSource database, String execution) throws SQLException {
        try (var connection = database.getConnection(); var query = connection.prepareStatement("""
                SELECT a.binding, a.scope FROM fixture_blob_admissions a
                JOIN write_commit_receipts r ON r.query_id=a.query_id AND r.commit_fingerprint=a.fingerprint
                WHERE a.query_id=? AND r.state='COMMITTED'
                """)) {
            query.setString(1, execution);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Committed Blob admission evidence is missing");
                return new OriginalBlobAdmissionEvidence(row.getBytes(1), row.getBytes(2));
            }
        }
    }
}
