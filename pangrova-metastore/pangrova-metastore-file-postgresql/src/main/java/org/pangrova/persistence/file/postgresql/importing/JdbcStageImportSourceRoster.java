package org.pangrova.persistence.file.postgresql.importing;

import org.pangrova.file.api.importing.StageImportManifest;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** Writes and verifies bounded pages of the original sealed Stage source inventory. */
final class JdbcStageImportSourceRoster {
    static final int PAGE_SIZE = 128;

    private record SourceRow(String digest, StageImportManifest.Source source) {}

    private JdbcStageImportSourceRoster() {}

    static void insert(Connection connection, StageImportManifest manifest) throws SQLException {
        var sources = manifest.sources();
        try (var statement = connection.prepareStatement("""
                INSERT INTO stage_import_manifest_sources
                    (import_id,source_sha256,relative_path,immutable_version,etag,size_bytes)
                SELECT ?,members.digest,members.path,members.version,members.etag,members.bytes
                FROM unnest(?::text[],?::text[],?::text[],?::text[],?::bigint[])
                    AS members(digest,path,version,etag,bytes)
                """)) {
            for (int offset = 0; offset < sources.size(); offset += PAGE_SIZE) {
                var page = sources.subList(offset, Math.min(offset + PAGE_SIZE, sources.size()));
                bindPage(connection, statement, manifest, page);
                if (statement.executeUpdate() != page.size()) {
                    throw new IllegalStateException("Stage import did not persist its exact source page");
                }
            }
        }
    }

    private static void bindPage(Connection connection, java.sql.PreparedStatement statement,
            StageImportManifest manifest, List<StageImportManifest.Source> members) throws SQLException {
        statement.setObject(1, manifest.importId());
        statement.setArray(2, connection.createArrayOf("text",
                members.stream().map(StageImportManifest.Source::sha256).toArray(String[]::new)));
        statement.setArray(3, connection.createArrayOf("text",
                members.stream().map(StageImportManifest.Source::relativePath).toArray(String[]::new)));
        statement.setArray(4, connection.createArrayOf("text",
                members.stream().map(StageImportManifest.Source::immutableVersion).toArray(String[]::new)));
        statement.setArray(5, connection.createArrayOf("text",
                members.stream().map(StageImportManifest.Source::etag).toArray(String[]::new)));
        statement.setArray(6, connection.createArrayOf("bigint",
                members.stream().map(StageImportManifest.Source::sizeBytes).toArray(Long[]::new)));
    }

    static void requireUnchanged(Connection connection, StageImportManifest manifest) throws SQLException {
        var expected = manifest.sources().stream().map(source -> new SourceRow(source.sha256(), source))
                .sorted(Comparator.comparing(SourceRow::digest)).toList();
        var observed = new ArrayList<SourceRow>(PAGE_SIZE);
        String after = "";
        try (var query = connection.prepareStatement("""
                SELECT source_sha256,relative_path,immutable_version,etag,size_bytes
                FROM stage_import_manifest_sources
                WHERE import_id=? AND source_sha256 COLLATE "C">?
                ORDER BY source_sha256 COLLATE "C" LIMIT ?
                """)) {
            query.setObject(1, manifest.importId());
            query.setInt(3, PAGE_SIZE);
            for (int start = 0; start <= expected.size(); start += PAGE_SIZE) {
                observed.clear();
                query.setString(2, after);
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        observed.add(new SourceRow(rows.getString(1), new StageImportManifest.Source(
                                rows.getString(2), rows.getString(3), rows.getString(4), rows.getLong(5))));
                    }
                }
                var original = expected.subList(start, Math.min(start + PAGE_SIZE, expected.size()));
                if (!original.equals(observed)) {
                    throw new IllegalStateException(
                            "Replayed Stage import differs from its original exact source roster");
                }
                if (observed.size() < PAGE_SIZE) {
                    return;
                }
                after = observed.get(observed.size() - 1).digest();
            }
        }
    }
}
