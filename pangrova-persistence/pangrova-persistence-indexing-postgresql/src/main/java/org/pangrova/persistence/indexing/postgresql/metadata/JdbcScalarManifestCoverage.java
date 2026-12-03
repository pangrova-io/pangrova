package org.pangrova.persistence.indexing.postgresql.metadata;

import org.pangrova.persistence.indexing.api.enums.ScalarGenerationCoverageState;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.ScalarGenerationCoverage;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Reads scalar publication metadata under the caller's exact repeatable-read observation. */
final class JdbcScalarManifestCoverage {
    private static final int FETCH_ROWS = 512;

    private JdbcScalarManifestCoverage() {}

    static ScalarGenerationCoverage read(Connection connection, IndexGenerationManifest manifest) throws SQLException {
        if (manifest.scalarSourceAuthority().filter(authority -> authority.verifies(manifest)).isEmpty()) {
            return new ScalarGenerationCoverage(ScalarGenerationCoverageState.INCONSISTENT, Optional.empty());
        }
        try {
            var streamed = readOrdered(connection, manifest);
            if (streamed.isPresent()) return streamed.orElseThrow();
            // PostgreSQL C order is UTF-8 byte order; Java's persisted transcript
            // uses UTF-16 String order. A legitimate supplementary/BMP inversion
            // takes the exact sorted fallback within the same RR snapshot.
            return readJavaOrdered(connection, manifest);
        } catch (IllegalArgumentException | ArithmeticException inconsistent) {
            // A malformed persisted mapping cannot establish even its complete
            // typed member inventory. SQL/connection failures are not swallowed.
            return new ScalarGenerationCoverage(ScalarGenerationCoverageState.INCONSISTENT, Optional.empty());
        }
    }

    private static Optional<ScalarGenerationCoverage> readOrdered(
            Connection connection, IndexGenerationManifest manifest) throws SQLException {
        var transcript = ScalarManifestTranscript.forManifest(manifest);
        Map<String, Long> indexedRows = new HashMap<>();
        String previous = null;
        try (var query = prepare(connection, manifest);
             var rows = query.executeQuery()) {
            while (rows.next()) {
                var mapping = IndexMetadataMapper.mapMapping(rows);
                if (previous != null && previous.compareTo(mapping.dataFilePath()) >= 0) {
                    return Optional.empty();
                }
                previous = mapping.dataFilePath();
                append(transcript, indexedRows, mapping);
            }
        }
        return Optional.of(finish(manifest, transcript, indexedRows));
    }

    private static ScalarGenerationCoverage readJavaOrdered(
            Connection connection, IndexGenerationManifest manifest) throws SQLException {
        List<IndexFileMapping> mappings;
        try (var query = prepare(connection, manifest);
             var rows = query.executeQuery()) {
            mappings = IndexMetadataMapper.mapMappingList(rows);
        }
        mappings.sort(Comparator.comparing(IndexFileMapping::dataFilePath));
        var transcript = ScalarManifestTranscript.forManifest(manifest);
        Map<String, Long> indexedRows = new HashMap<>();
        for (var mapping : mappings) {
            append(transcript, indexedRows, mapping);
        }
        return finish(manifest, transcript, indexedRows);
    }

    private static PreparedStatement prepare(
            Connection connection, IndexGenerationManifest manifest) throws SQLException {
        var query = connection.prepareStatement("""
                SELECT * FROM index_file_mappings WHERE index_id=? AND generation=?
                ORDER BY data_file_path COLLATE "C"
                """);
        try {
            query.setString(1, manifest.indexId());
            query.setInt(2, manifest.generation());
            query.setFetchSize(FETCH_ROWS);
            return query;
        } catch (SQLException | RuntimeException failure) {
            try {
                query.close();
            } catch (SQLException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    private static void append(ScalarManifestTranscript transcript,
            Map<String, Long> indexedRows, IndexFileMapping mapping) {
        if (indexedRows.putIfAbsent(mapping.dataFilePath(), mapping.rowCount()) != null) {
            throw new IllegalArgumentException("Duplicate scalar publication member");
        }
        transcript.append(mapping);
    }

    private static ScalarGenerationCoverage finish(IndexGenerationManifest manifest,
            ScalarManifestTranscript transcript, Map<String, Long> indexedRows) {
        var state = transcript.finish().matches(manifest)
                ? ScalarGenerationCoverageState.VERIFIED : ScalarGenerationCoverageState.INCONSISTENT;
        return new ScalarGenerationCoverage(state, Optional.of(indexedRows));
    }
}
