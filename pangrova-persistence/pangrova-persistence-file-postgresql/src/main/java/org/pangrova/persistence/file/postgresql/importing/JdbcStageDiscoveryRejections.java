package org.pangrova.persistence.file.postgresql.importing;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.RelativeObjectPath;
import org.pangrova.common.enums.StageDiscoveryFailureCode;
import org.pangrova.common.file.StageSourceSelection;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.object.FileStat;
import org.pangrova.persistence.file.api.importing.StageImportJobStore.Submission;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Objects;
import java.util.UUID;

/** Positive rejected HEAD evidence; no source admission, copy or cleanup authority. */
final class JdbcStageDiscoveryRejections {
    private static final int MAX_HEAD_ETAG_BYTES = 4096;

    private JdbcStageDiscoveryRejections() {}

    // A successful HEAD without immutable metadata is not a StageImportManifest.Source.
    record Observation(String relativePath, String immutableVersion, String etag, long sizeBytes) {
        Observation {
            RelativeObjectPath.require(relativePath);
            etag = Objects.requireNonNullElse(etag, "");
            if (sizeBytes < 0 || (!etag.isEmpty() && (etag.isBlank()
                    || etag.getBytes(StandardCharsets.UTF_8).length > MAX_HEAD_ETAG_BYTES
                    || etag.codePoints().anyMatch(Character::isISOControl)))) {
                throw denied();
            }
        }

        String sourceSha256() {
            return immutableVersion == null ? null
                    : new StageImportManifest.Source(relativePath, immutableVersion, etag, sizeBytes).sha256();
        }
    }

    record Rejection(StageSourceSelection.Source expected, Observation observed,
                     StageDiscoveryFailureCode failureCode) {}

    /** Both discovery modes require the actual durable rejection authority. */
    static void requireAuthority(Connection connection) throws SQLException {
        try (var query = connection.prepareStatement("SELECT 1 FROM stage_import_discovery_rejections WHERE FALSE");
                var rows = query.executeQuery()) {
            if (rows.next()) throw new IllegalStateException("Unexpected Stage rejection authority proof");
        }
    }

    static Rejection rejection(Submission submission, FileStat stat) {
        return rejection(submission, new Observation(stat.path(), stat.immutableVersionId(), stat.etag(),
                stat.size()));
    }

    private static Rejection rejection(Submission submission, Observation observed) {
        var expected = submission.selection().requireSource(observed.relativePath());
        StageDiscoveryFailureCode code;
        if (observed.immutableVersion() == null) {
            code = StageDiscoveryFailureCode.STAGE_SOURCE_IMMUTABLE_VERSION_UNAVAILABLE;
        } else if (expected.immutableVersionId() == null) {
            throw denied();
        } else if (!expected.immutableVersionId().equals(observed.immutableVersion())) {
            code = StageDiscoveryFailureCode.STAGE_SOURCE_VERSION_CHANGED;
        } else if (expected.sizeBytes().longValue() != observed.sizeBytes()) {
            code = StageDiscoveryFailureCode.STAGE_SOURCE_SIZE_MISMATCH;
        } else {
            throw denied();
        }
        return new Rejection(expected, observed, code);
    }

    static void retain(Connection connection, UUID importId, Rejection rejection) throws SQLException {
        var expected = rejection.expected();
        var observed = rejection.observed();
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_discovery_rejections(import_id,relative_path,expected_version,
                    expected_size_bytes,observed_version,observed_size_bytes,observed_etag,observed_source_sha256,
                    failure_code)
                VALUES(?,?,?,?,?,?,?,?,?)
                """)) {
            insert.setObject(1, importId);
            insert.setString(2, expected.relativePath());
            insert.setString(3, expected.immutableVersionId());
            if (expected.sizeBytes() == null) insert.setNull(4, Types.BIGINT);
            else insert.setLong(4, expected.sizeBytes());
            insert.setString(5, observed.immutableVersion());
            insert.setLong(6, observed.sizeBytes());
            insert.setString(7, observed.etag());
            insert.setString(8, observed.sourceSha256());
            insert.setString(9, rejection.failureCode().name());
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
                var observed = new Observation(rows.getString(1), rows.getString(4), rows.getString(6),
                        rows.getLong(5));
                var rejection = rejection(submission, observed);
                String digest = observed.sourceSha256();
                String storedDigest = rows.getString(7);
                if (!Objects.equals(rejection.expected().immutableVersionId(), rows.getString(2))
                        || !Objects.equals(rejection.expected().sizeBytes(), rows.getObject(3, Long.class))
                        || (digest == null ? storedDigest != null : !Sha256Digests.equalSha256(digest, storedDigest))
                        || !rejection.failureCode().name().equals(rows.getString(8)) || rows.next()) throw denied();
                return rejection;
            }
        }
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Exact Stage discovery rejection evidence is unavailable");
    }
}
