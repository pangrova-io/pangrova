package org.pangrova.persistence.indexing.postgresql.metadata;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

import org.pangrova.persistence.catalog.api.exception.MetastoreException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.statistics.DataFileStatistics;
import org.pangrova.connector.api.index.statistics.FileColumnStatistics;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * JDBC operations for file column statistics (L0 pruning support).
 */
final class JdbcIndexStatisticsStore extends JdbcIndexMetadataStoreBase {

    private static final String INSERT_PAGE = """
            INSERT INTO file_column_statistics
                (tenant_id, catalog_name, schema_name, table_name, data_file_path, snapshot_id,
                 column_name, min_value, max_value, null_count, row_count,
                 approximate_ndv, total_size_bytes, created_at)
            SELECT ?, ?, ?, ?, entry.data_file_path, entry.snapshot_id, entry.column_name,
                   entry.min_value, entry.max_value, entry.null_count, entry.row_count,
                   entry.approximate_ndv, entry.total_size_bytes, CURRENT_TIMESTAMP
            FROM unnest(CAST(? AS text[]), CAST(? AS text[]), CAST(? AS text[]),
                        CAST(? AS text[]), CAST(? AS text[]), CAST(? AS bigint[]),
                        CAST(? AS bigint[]), CAST(? AS bigint[]), CAST(? AS bigint[])) WITH ORDINALITY
                AS entry(data_file_path, snapshot_id, column_name, min_value, max_value,
                         null_count, row_count, approximate_ndv, total_size_bytes, ordinal)
            ORDER BY entry.ordinal
            """;
    private static final String DELETE_PAGE = """
            DELETE FROM file_column_statistics
            WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND table_name=?
              AND snapshot_id=? AND data_file_path=ANY(?)
            """;

    JdbcIndexStatisticsStore(DataSource dataSource) {
        super(dataSource);
    }

    void batchInsertFileStatistics(
            String tenantId, String catalog, String schema, String table,
            List<DataFileStatistics> statistics) {
        requireScope(tenantId, "tenantId");
        statistics.forEach(statisticsRow -> requireScope(statisticsRow.snapshotId(), "snapshotId"));
        if (statistics.isEmpty()) {
            return;
        }
        try (Connection conn = dataSource().getConnection();
             PreparedStatement insert = conn.prepareStatement(INSERT_PAGE)) {
            conn.setAutoCommit(false);
            try {
                replaceSnapshotFiles(conn, tenantId, catalog, schema, table, statistics);
                insert.setString(1, tenantId);
                insert.setString(2, catalog);
                insert.setString(3, schema);
                insert.setString(4, table);
                insertStatisticsPages(conn, insert, statistics);
                conn.commit();
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(conn, failure);
                throw failure;
            }
        } catch (SQLException e) {
            throw new MetastoreException("Batch insert file statistics failed", e);
        }
    }

    private static void replaceSnapshotFiles(Connection connection, String tenantId,
            String catalog, String schema, String table, List<DataFileStatistics> statistics) throws SQLException {
        var identities = statistics.stream().map(file ->
                statisticsIdentity(tenantId, catalog, schema, table, file)).sorted().toList();
        if (identities.stream().distinct().count() != identities.size()) {
            throw new IllegalArgumentException("Statistics batch contains duplicate snapshot/file identities");
        }
        // One transaction-scoped lock per table/snapshot, not per file: large
        // commits must not exhaust PostgreSQL's shared advisory-lock capacity.
        // Hash collisions may add contention, but never establish row identity;
        // every deletion uses one exact snapshot and its own selected paths.
        // Order by the actual lock key, not the full identity: even a hash
        // collision must not invert lock order between two overlapping batches.
        var lockKeys = statistics.stream().map(file ->
                statisticsScopeIdentity(tenantId, catalog, schema, table, file.snapshotId()))
                .distinct().map(identity -> Long.parseUnsignedLong(
                        Sha256Digests.sha256Hex("file-statistics:" + identity).substring(0, 16), 16))
                .distinct().sorted().toList();
        try (var lock = connection.prepareStatement("SELECT pg_advisory_xact_lock(?)")) {
            for (long lockKey : lockKeys) {
                lock.setLong(1, lockKey);
                try (var result = lock.executeQuery()) {
                    if (!result.next()) throw new SQLException("Statistics ownership lock returned no result");
                }
            }
        }
        try (var delete = connection.prepareStatement(DELETE_PAGE)) {
            delete.setString(1, tenantId);
            delete.setString(2, catalog);
            delete.setString(3, schema);
            delete.setString(4, table);
            for (int offset = 0; offset < statistics.size(); ) {
                int count = Math.min(BATCH_PARTITION_SIZE, statistics.size() - offset);
                Map<String, List<String>> pathsBySnapshot = new LinkedHashMap<>();
                for (var file : statistics.subList(offset, offset + count)) {
                    pathsBySnapshot.computeIfAbsent(file.snapshotId(), ignored -> new ArrayList<>())
                            .add(file.dataFilePath());
                }
                // Keep the snapshot scalar and paths in one bounded indexed selection.
                // A mixed snapshot/path join can repeatedly scan the whole statistics cohort.
                for (var entry : pathsBySnapshot.entrySet()) {
                    try (var paths = JdbcArraySelection.create(connection, entry.getValue())) {
                        delete.setString(5, entry.getKey());
                        delete.setArray(6, paths.array());
                        delete.executeUpdate();
                    }
                }
                offset += count;
            }
        }
    }

    private static String statisticsIdentity(String tenantId, String catalog, String schema,
            String table, DataFileStatistics file) {
        return statisticsScopeIdentity(tenantId, catalog, schema, table, file.snapshotId())
                + file.dataFilePath().length() + ':' + file.dataFilePath();
    }

    private static String statisticsScopeIdentity(String tenantId, String catalog, String schema,
            String table, String snapshotId) {
        var key = new StringBuilder();
        for (String part : List.of(tenantId, catalog, schema, table, snapshotId)) {
            key.append(part.length()).append(':').append(part);
        }
        return key.toString();
    }

    private static void insertStatisticsPages(Connection connection, PreparedStatement insert,
            List<DataFileStatistics> statistics) throws SQLException {
        // Bound the physical column rows, not just files: a wide schema can
        // contain many statistics per file. No full input-sized JDBC batch is retained.
        List<StatisticsRow> page = new ArrayList<>(BATCH_PARTITION_SIZE);
        for (var fileStat : statistics) {
            if (fileStat.columnStatistics().stream().map(FileColumnStatistics::columnName).distinct().count()
                    != fileStat.columnStatistics().size()) {
                throw new IllegalArgumentException("Statistics file contains duplicate column names");
            }
            for (var column : fileStat.columnStatistics()) {
                page.add(new StatisticsRow(fileStat, column));
                if (page.size() == BATCH_PARTITION_SIZE) {
                    insertPage(connection, insert, page);
                    page.clear();
                }
            }
        }
        if (!page.isEmpty()) {
            insertPage(connection, insert, page);
        }
    }

    private static void insertPage(Connection connection, PreparedStatement insert, List<StatisticsRow> page)
            throws SQLException {
        try (var paths = JdbcArraySelection.create(connection, "text",
                    page.stream().map(row -> row.file().dataFilePath()).toArray(String[]::new));
                var snapshots = JdbcArraySelection.create(connection, "text",
                    page.stream().map(row -> row.file().snapshotId()).toArray(String[]::new));
                var columns = JdbcArraySelection.create(connection, "text",
                    page.stream().map(row -> row.column().columnName()).toArray(String[]::new));
                var minimums = JdbcArraySelection.create(connection, "text",
                    page.stream().map(row -> text(row.column().minValue())).toArray(String[]::new));
                var maximums = JdbcArraySelection.create(connection, "text",
                    page.stream().map(row -> text(row.column().maxValue())).toArray(String[]::new));
                var nullCounts = JdbcArraySelection.create(connection, "bigint",
                    page.stream().map(row -> row.column().nullCount()).toArray(Long[]::new));
                var rowCounts = JdbcArraySelection.create(connection, "bigint",
                    page.stream().map(row -> row.column().rowCount()).toArray(Long[]::new));
                var distinctCounts = JdbcArraySelection.create(connection, "bigint",
                    page.stream().map(row -> row.column().approximateNdv()).toArray(Long[]::new));
                var sizes = JdbcArraySelection.create(connection, "bigint",
                    page.stream().map(row -> row.column().totalSizeBytes()).toArray(Long[]::new))) {
            int parameter = 5;
            insert.setArray(parameter++, paths.array());
            insert.setArray(parameter++, snapshots.array());
            insert.setArray(parameter++, columns.array());
            insert.setArray(parameter++, minimums.array());
            insert.setArray(parameter++, maximums.array());
            insert.setArray(parameter++, nullCounts.array());
            insert.setArray(parameter++, rowCounts.array());
            insert.setArray(parameter++, distinctCounts.array());
            insert.setArray(parameter, sizes.array());
            insert.executeUpdate();
        }
    }

    private static String text(Comparable<?> value) {
        return value == null ? null : value.toString();
    }

    private record StatisticsRow(DataFileStatistics file, FileColumnStatistics column) { }

    void deleteFileStatistics(String tenantId, String catalog, String schema, String table,
                             List<String> dataFilePaths) {
        requireScope(tenantId, "tenantId");
        if (dataFilePaths.isEmpty()) {
            return;
        }
        String sql = "DELETE FROM file_column_statistics "
                + "WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND table_name=? "
                + "AND data_file_path = ANY(?)";
        try (Connection connection = dataSource().getConnection();
                JdbcArraySelection paths = JdbcArraySelection.create(connection, dataFilePaths);
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, tenantId);
            statement.setString(2, catalog);
            statement.setString(3, schema);
            statement.setString(4, table);
            statement.setArray(5, paths.array());
            statement.executeUpdate();
        } catch (SQLException failure) {
            throw new MetastoreException("Delete scoped file statistics failed", failure);
        }
    }

    Map<String, List<FileColumnStatistics>> getFileStatistics(
            String tenantId, String catalog, String schema, String table, String snapshotId,
            List<String> dataFilePaths, List<String> columns) {
        requireScope(tenantId, "tenantId");
        requireScope(snapshotId, "snapshotId");
        if (dataFilePaths.isEmpty() || columns.isEmpty()) {
            return Map.of();
        }
        String sql = "SELECT data_file_path, column_name, min_value, max_value, "
                + "null_count, row_count, approximate_ndv, total_size_bytes "
                + "FROM file_column_statistics "
                + "WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND table_name=? AND snapshot_id=? "
                + "AND data_file_path = ANY(?) AND column_name = ANY(?)";
        try (Connection connection = dataSource().getConnection();
                JdbcArraySelection paths = JdbcArraySelection.create(connection, dataFilePaths);
                JdbcArraySelection columnNames = JdbcArraySelection.create(connection, columns);
                PreparedStatement statement = connection.prepareStatement(sql)) {
            bindFileStatsQuery(statement, tenantId, catalog, schema, table, snapshotId, paths, columnNames);
            try (var result = statement.executeQuery()) {
                return mapFileStatistics(result);
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Read scoped file statistics failed", failure);
        }
    }

    private static void bindFileStatsQuery(PreparedStatement ps, String tenantId, String catalog,
                                           String schema, String table, String snapshotId,
                                           JdbcArraySelection paths, JdbcArraySelection columns) throws SQLException {
        int idx = 1;
        ps.setString(idx++, tenantId);
        ps.setString(idx++, catalog);
        ps.setString(idx++, schema);
        ps.setString(idx++, table);
        ps.setString(idx++, snapshotId);
        ps.setArray(idx++, paths.array());
        ps.setArray(idx, columns.array());
    }

    private static void requireScope(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must be present for file statistics access");
        }
    }

    private static Map<String, List<FileColumnStatistics>> mapFileStatistics(
            java.sql.ResultSet rs) throws SQLException {
        Map<String, List<FileColumnStatistics>> result = new HashMap<>();
        while (rs.next()) {
            String filePath = rs.getString("data_file_path");
            var stat = new FileColumnStatistics(
                    rs.getString("column_name"),
                    rs.getString("min_value"),
                    rs.getString("max_value"),
                    rs.getLong("null_count"),
                    rs.getLong("row_count"),
                    rs.getLong("approximate_ndv"),
                    rs.getLong("total_size_bytes"));
            result.computeIfAbsent(filePath, k -> new ArrayList<>()).add(stat);
        }
        return result;
    }
}
