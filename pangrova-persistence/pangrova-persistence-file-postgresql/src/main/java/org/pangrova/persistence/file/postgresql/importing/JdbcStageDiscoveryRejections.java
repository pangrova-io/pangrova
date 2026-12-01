package org.pangrova.persistence.file.postgresql.importing;

import org.pangrova.common.file.StageDiscoveryFailureCode;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Submission;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

/** Positive mismatching immutable HEAD evidence; no source admission, copy or cleanup authority. */
final class JdbcStageDiscoveryRejections {
    private JdbcStageDiscoveryRejections() {}

    record Rejection(StageImportManifest.Source observed, StageDiscoveryFailureCode failureCode) {}

    /** Admission for EXPECTED_EXACT requires the actual durable rejection authority. */
    static void requireAuthority(Connection connection) throws SQLException {
        try (var query = connection.prepareStatement("SELECT 1 FROM stage_import_discovery_rejections WHERE FALSE");
                var rows = query.executeQuery()) {
            if (rows.next()) throw new IllegalStateException("Unexpected Stage rejection authority proof");
        }
    }

    static void retain(Connection connection, UUID importId, StageSourceSelection.Source expected,
            StageImportManifest.Source observed) throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_discovery_rejections(import_id,relative_path,expected_version,
                    expected_size_bytes,observed_version,observed_size_bytes,observed_etag,observed_source_sha256)
                VALUES(?,?,?,?,?,?,?,?)
                """)) {
            insert.setObject(1, importId);
            insert.setString(2, expected.relativePath());
            insert.setString(3, expected.immutableVersionId());
            insert.setLong(4, expected.sizeBytes());
            insert.setString(5, observed.immutableVersion());
            insert.setLong(6, observed.sizeBytes());
            insert.setString(7, observed.etag());
            insert.setString(8, observed.sha256());
            if (insert.executeUpdate() != 1) throw denied();
        }
    }

    /** Immutable evidence is readable in the source page's read-only repeatable-read transaction. */
    static Rejection require(Connection connection, Submission submission) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT relative_path,expected_version,expected_size_bytes,observed_version,observed_size_bytes,
                       observed_etag,observed_source_sha256,failure_code
                FROM stage_import_discovery_rejections WHERE import_id=?
                """)) {
            query.setObject(1, submission.importId());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw denied();
                var observed = new StageImportManifest.Source(rows.getString(1), rows.getString(4),
                        rows.getString(6), rows.getLong(5));
                var expected = submission.expectation(observed.relativePath()).orElseThrow(
                        JdbcStageDiscoveryRejections::denied);
                StageDiscoveryFailureCode failureCode = expected.immutableVersionId()
                        .equals(observed.immutableVersion())
                        ? StageDiscoveryFailureCode.STAGE_SOURCE_SIZE_MISMATCH
                        : StageDiscoveryFailureCode.STAGE_SOURCE_VERSION_CHANGED;
                if (!expected.immutableVersionId().equals(rows.getString(2))
                        || expected.sizeBytes().longValue() != rows.getLong(3)
                        || submission.matchesExpectedSource(observed)
                        || !observed.sha256().equals(rows.getString(7))
                        || !failureCode.name().equals(rows.getString(8)) || rows.next()) throw denied();
                return new Rejection(observed, failureCode);
            }
        }
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Exact Stage discovery rejection evidence is unavailable");
    }
}
