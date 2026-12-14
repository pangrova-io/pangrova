package org.pangrova.persistence.file.postgresql.directory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

import org.pangrova.file.api.exception.FileStorageException;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;
import org.pangrova.filesystem.api.object.FileListing;
import org.pangrova.persistence.file.api.directory.FileDirectoryIndex;
import org.pangrova.file.api.directory.DirectoryRefresh;
import org.pangrova.file.api.directory.DirectoryRefresh.RefreshToken;
import org.pangrova.file.api.directory.FileDirectoryReference;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.filesystem.api.object.FileStat;

/**
 * Durable directory observations. Pages remain private until a terminal page is
 * recorded and atomically published. New refreshes fence old attempts; failed or
 * partial scans never remove published files. No file bytes are stored here.
 */
public final class JdbcFileDirectoryIndex implements FileDirectoryIndex {
    private static final String COLUMNS = "file_space_id, relative_path, size_bytes, "
            + "last_modified, etag, content_type, provider_version, md5";
    private final DataSource source;

    public JdbcFileDirectoryIndex(DataSource source) {
        this.source = Objects.requireNonNull(source, "source");
    }

    /** Resolves a positive publication of the already authorized Stage definition. */
    @Override
    public FileDirectoryReference reference(FileSpace space) {
        return transaction(connection -> {
            UUID generation = lockDefinition(connection, space);
            if (generation == null) {
                throw invalid("Stage directory has no qualified published generation");
            }
            return new FileDirectoryReference(space.id(), space.updatedAt(), generation);
        });
    }

    private static UUID lockDefinition(Connection connection, FileSpace space) throws SQLException {
        if (space.type() != FileSpaceType.STAGE || !space.directoryEnabled()) {
            throw invalid("Stage directory is not enabled");
        }
        try (var query = connection.prepareStatement(
                "SELECT published_directory_generation_id FROM file_space_registry "
                + "WHERE space_type='STAGE' AND catalog_name=? AND schema_name=? AND space_name=? "
                + "AND directory_enabled AND created_at=? AND updated_at=? AND file_space_id=? FOR SHARE")) {
            query.setString(1, space.catalog());
            query.setString(2, space.schema());
            query.setString(3, space.name());
            JdbcOperations.setInstant(query, 4, space.createdAt());
            JdbcOperations.setInstant(query, 5, space.updatedAt());
            query.setObject(6, space.id());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw invalid("Stage definition changed before directory binding");
                return row.getObject(1, UUID.class);
            }
        }
    }

    /** Starts a full or directory-scoped refresh and fences an earlier unfinished scan. */
    @Override
    public RefreshToken begin(FileSpace space, String subpath) {
        String prefix = DirectoryRefresh.normalizeSubpath(subpath);
        return transaction(connection -> {
            UUID id;
            try (var query = connection.prepareStatement("SELECT file_space_id, updated_at, created_at, "
                    + "directory_enabled FROM file_space_registry WHERE space_type='STAGE' "
                    + "AND catalog_name=? AND schema_name=? AND space_name=? FOR UPDATE")) {
                query.setString(1, space.catalog());
                query.setString(2, space.schema());
                query.setString(3, space.name());
                try (var row = query.executeQuery()) {
                    if (!row.next() || !row.getBoolean("directory_enabled")) {
                        throw invalid("Stage directory is not enabled");
                    }
                    if (!row.getObject("file_space_id", UUID.class).equals(space.id())
                            || !JdbcOperations.getInstant(row, "updated_at").equals(space.updatedAt())
                            || !JdbcOperations.getInstant(row, "created_at").equals(space.createdAt())) {
                        throw invalid("Stage definition changed before refresh");
                    }
                    id = row.getObject("file_space_id", UUID.class);
                }
            }
            deleteRefresh(connection, id);
            UUID refresh = UUID.randomUUID();
            try (var insert = connection.prepareStatement("INSERT INTO file_directory_refresh "
                    + "(file_space_id, refresh_id, space_updated_at, subpath) VALUES (?,?,?,?)")) {
                insert.setObject(1, id);
                insert.setObject(2, refresh);
                JdbcOperations.setInstant(insert, 3, space.updatedAt());
                insert.setString(4, prefix);
                insert.executeUpdate();
            }
            return new RefreshToken(id, refresh);
        });
    }

    /** Records exactly the expected page and its checkpoint in one transaction. */
    @Override
    public void append(RefreshToken token, String expectedPageToken, FileListing page) {
        Objects.requireNonNull(page, "page");
        if (page.files().size() > 1000) {
            throw invalid("Directory refresh pages must contain at most 1000 objects");
        }
        transaction(connection -> {
            Progress progress = lockProgress(connection, token);
            if (progress.complete() || !Objects.equals(progress.nextPageToken(), expectedPageToken)) {
                throw invalid("Directory refresh page is stale or already complete");
            }
            if (page.nextPageToken() != null && (page.nextPageToken().isEmpty()
                    || page.nextPageToken().equals(expectedPageToken))) {
                throw invalid("Directory refresh continuation did not advance");
            }
            // A repeated key invalidates the scan. The pending primary key checks every
            // page without retaining the entire directory in the Coordinator heap.
            try (var insert = connection.prepareStatement("INSERT INTO file_directory_pending ("
                    + COLUMNS + ") VALUES (?,?,?,?,?,?,?,?)")) {
                for (FileStat file : page.files()) {
                    DirectoryRefresh.validatePath(file.path());
                    if (!within(file.path(), progress.subpath())) {
                        throw invalid("Directory observation is outside the refresh subpath");
                    }
                    bind(insert, token.spaceId(), file);
                    insert.addBatch();
                }
                insert.executeBatch();
            } catch (SQLException failure) {
                if ("23505".equals(failure.getSQLState())) {
                    throw invalid("Directory refresh repeated a relative path");
                }
                throw failure;
            }
            try (var update = connection.prepareStatement("UPDATE file_directory_refresh SET "
                    + "next_page_token=?, page_number=page_number+1, scan_complete=? WHERE file_space_id=?")) {
                update.setString(1, page.nextPageToken());
                update.setBoolean(2, page.nextPageToken() == null);
                update.setObject(3, token.spaceId());
                update.executeUpdate();
            }
            return null;
        });
    }

    /** Publishes a complete scan; deletion is restricted to its exact directory boundary. */
    @Override
    public long publish(RefreshToken token) {
        return transaction(connection -> {
            Progress progress = lockProgress(connection, token);
            if (!progress.complete()) {
                throw invalid("An incomplete directory scan cannot be published");
            }
            long count = publishRows(connection, token.spaceId(), progress.subpath());
            // The registry row is already locked by lockProgress. A complete full refresh
            // establishes the first generation; a scoped refresh cannot qualify untouched
            // historical observations. Once qualified, every publication replaces the identity.
            try (var update = connection.prepareStatement("""
                    UPDATE file_space_registry SET published_directory_generation_id =
                        CASE WHEN ?='' OR published_directory_generation_id IS NOT NULL THEN ? ELSE NULL END
                    WHERE file_space_id=?
                    """)) {
                update.setString(1, progress.subpath());
                update.setObject(2, token.refreshId());
                update.setObject(3, token.spaceId());
                if (update.executeUpdate() != 1) throw invalid("Stage changed before directory publication");
            }
            deleteRefresh(connection, token.spaceId());
            return count;
        });
    }

    private static long publishRows(Connection connection, UUID spaceId, String subpath) throws SQLException {
        // The actual published row set, not qualification/generation state, selects
        // the empty-index optimization. Historical unqualified rows still take the delta path.
        if (!hasPublishedRows(connection, spaceId)) {
            try (var insert = connection.prepareStatement("INSERT INTO file_directory_index ("
                    + COLUMNS + ") SELECT " + COLUMNS + " FROM file_directory_pending WHERE file_space_id=?")) {
                insert.setObject(1, spaceId);
                return insert.executeLargeUpdate();
            }
        }
        // The completed pending inventory is exact under the existing registry/refresh locks.
        // Keep physically identical published entries and replace only the actual delta.
        try (var delete = connection.prepareStatement("""
                DELETE FROM file_directory_index published
                WHERE published.file_space_id=?
                  AND (?='' OR published.relative_path=? OR starts_with(published.relative_path,?))
                  AND NOT EXISTS (
                      SELECT 1 FROM file_directory_pending pending
                      WHERE pending.file_space_id=published.file_space_id
                        AND pending.relative_path=published.relative_path)
                """)) {
            delete.setObject(1, spaceId);
            delete.setString(2, subpath);
            delete.setString(3, subpath);
            delete.setString(4, subpath + "/");
            delete.executeUpdate();
        }
        try (var insert = connection.prepareStatement("INSERT INTO file_directory_index (" + COLUMNS + ") "
                + "SELECT " + COLUMNS + " " + """
                    FROM file_directory_pending pending WHERE pending.file_space_id=?
                    AND NOT EXISTS (
                        SELECT 1 FROM file_directory_index published
                        WHERE published.file_space_id=pending.file_space_id
                          AND published.relative_path=pending.relative_path
                          AND ROW(published.size_bytes,published.last_modified,published.etag,
                              published.content_type,published.provider_version,published.md5)
                              IS NOT DISTINCT FROM ROW(pending.size_bytes,pending.last_modified,pending.etag,
                              pending.content_type,pending.provider_version,pending.md5))
                    ON CONFLICT (file_space_id,relative_path) DO UPDATE SET
                        size_bytes=excluded.size_bytes,last_modified=excluded.last_modified,
                        etag=excluded.etag,content_type=excluded.content_type,
                        provider_version=excluded.provider_version,md5=excluded.md5
                    """)) {
            insert.setObject(1, spaceId);
            insert.executeLargeUpdate();
        }
        // The public result counts every observed file, including retained identical entries.
        long count;
        try (var query = connection.prepareStatement(
                "SELECT count(*) FROM file_directory_pending WHERE file_space_id=?")) {
            query.setObject(1, spaceId);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new SQLException("Directory inventory count returned no row");
                count = rows.getLong(1);
            }
        }
        return count;
    }

    private static boolean hasPublishedRows(Connection connection, UUID spaceId) throws SQLException {
        try (var query = connection.prepareStatement(
                "SELECT 1 FROM file_directory_index WHERE file_space_id=? LIMIT 1")) {
            query.setObject(1, spaceId);
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
        }
    }

    /** Abandons only this attempt, even if a newer refresh has already replaced it. */
    @Override
    public void abort(RefreshToken token) {
        transaction(connection -> {
            try (var delete = connection.prepareStatement("DELETE FROM file_directory_refresh "
                    + "WHERE file_space_id=? AND refresh_id=?")) {
                delete.setObject(1, token.spaceId());
                delete.setObject(2, token.refreshId());
                delete.executeUpdate();
            }
            return null;
        });
    }

    /** Reads published metadata for diagnostics; this is not a relational SQL execution path. */
    @Override
    public List<FileStat> page(FileSpace space, String after, int limit) {
        if (limit < 1 || limit > 1000) {
            throw new IllegalArgumentException("Directory page size must be between 1 and 1000");
        }
        return transaction(connection -> {
            // Hold the captured definition through this diagnostic page. A same-name
            // replacement must not receive authority from the caller's old FileSpace.
            lockDefinition(connection, space);
            List<FileStat> files = new ArrayList<>();
            try (var query = connection.prepareStatement("SELECT * FROM file_directory_index "
                    + "WHERE file_space_id=? AND relative_path > ? ORDER BY relative_path LIMIT ?")) {
                query.setObject(1, space.id());
                query.setString(2, after == null ? "" : after);
                query.setInt(3, limit);
                try (var row = query.executeQuery()) {
                    while (row.next()) {
                        files.add(new FileStat(row.getString("relative_path"), row.getLong("size_bytes"),
                                JdbcOperations.getInstant(row, "last_modified"), row.getString("etag"),
                                row.getString("content_type"), row.getString("provider_version"),
                                row.getString("md5")));
                    }
                }
            }
            return List.copyOf(files);
        });
    }

    private static Progress lockProgress(Connection connection, RefreshToken token) throws SQLException {
        Instant revision;
        // Use the same lock order as DDL/begin, including when a stage is dropped.
        try (var query = connection.prepareStatement("SELECT updated_at, directory_enabled "
                + "FROM file_space_registry WHERE file_space_id=? FOR UPDATE")) {
            query.setObject(1, token.spaceId());
            try (var row = query.executeQuery()) {
                if (!row.next() || !row.getBoolean("directory_enabled")) {
                    throw invalid("Stage was dropped or its directory disabled");
                }
                revision = JdbcOperations.getInstant(row, "updated_at");
            }
        }
        try (var query = connection.prepareStatement("SELECT * FROM file_directory_refresh "
                + "WHERE file_space_id=? AND refresh_id=? FOR UPDATE")) {
            query.setObject(1, token.spaceId());
            query.setObject(2, token.refreshId());
            try (var row = query.executeQuery()) {
                if (!row.next()) {
                    throw invalid("Directory refresh was superseded or finished");
                }
                if (!revision.equals(JdbcOperations.getInstant(row, "space_updated_at"))) {
                    throw invalid("Stage definition changed during directory refresh");
                }
                return new Progress(row.getString("subpath"), row.getString("next_page_token"),
                        row.getBoolean("scan_complete"));
            }
        }
    }

    private static void bind(PreparedStatement statement, UUID id, FileStat file) throws SQLException {
        statement.setObject(1, id);
        statement.setString(2, file.path());
        statement.setLong(3, file.size());
        JdbcOperations.setInstant(statement, 4, file.lastModified());
        statement.setString(5, file.etag());
        statement.setString(6, file.contentType());
        statement.setString(7, file.providerVersion());
        statement.setString(8, file.md5());
    }

    private static void deleteRefresh(Connection connection, UUID id) throws SQLException {
        try (var delete = connection.prepareStatement("DELETE FROM file_directory_refresh WHERE file_space_id=?")) {
            delete.setObject(1, id);
            delete.executeUpdate();
        }
    }

    private <T> T transaction(JdbcOperations.SqlFunction<Connection, T> action) {
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            try {
                T result = action.apply(connection);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                try {
                    connection.rollback();
                } catch (SQLException | RuntimeException | Error rollback) {
                    if (rollback != failure) failure.addSuppressed(rollback);
                }
                throw failure;
            }
        } catch (SQLException failure) {
            throw new FileStorageException("Directory index transaction failed", failure);
        }
    }

    private static boolean within(String path, String prefix) {
        return prefix.isEmpty() || path.equals(prefix) || path.startsWith(prefix + "/");
    }

    private static FileStorageException invalid(String message) {
        return new FileStorageException(message);
    }

    private record Progress(String subpath, String nextPageToken, boolean complete) {}
}
