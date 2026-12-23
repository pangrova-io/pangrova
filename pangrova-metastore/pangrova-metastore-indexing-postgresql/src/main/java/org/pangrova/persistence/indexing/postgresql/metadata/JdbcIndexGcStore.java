package org.pangrova.persistence.indexing.postgresql.metadata;

import javax.sql.DataSource;

import org.pangrova.persistence.indexing.api.metadata.CacheEvent;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.OrphanRemoval;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeRetiredPublication;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeRetiredOutput;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeOutputAbsence;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.StaleMappingPage;
import org.pangrova.persistence.indexing.postgresql.metadata.JdbcMappedArtifactRetirementStore.RetiredPath;
import org.pangrova.indexing.api.enums.IndexState;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.sql.SQLException;
import org.pangrova.persistence.catalog.api.exception.MetastoreException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * JDBC operations for GC-related queries: orphan marking, stale file mappings,
 * cache events, and circuit breaker state.
 */
final class JdbcIndexGcStore extends JdbcIndexMetadataStoreBase {

    private static final String REMOVE_ORPHAN_MAPPINGS = """
        WITH candidates(data_file_path, index_file_path, generation, last_verified_at, created_at) AS (
            SELECT * FROM unnest(?::text[], ?::text[], ?::integer[], ?::bigint[], ?::timestamp[])
        ),
        removed AS (
            DELETE FROM index_file_mappings AS mapping
            USING candidates
            WHERE mapping.index_id = ?
              AND mapping.data_file_path = candidates.data_file_path
              AND mapping.index_file_path = candidates.index_file_path
              AND mapping.generation = candidates.generation
              AND mapping.last_verified_at = candidates.last_verified_at
              AND mapping.created_at = candidates.created_at
              AND NOT EXISTS (SELECT 1 FROM scalar_index_artifact_intents i
                  WHERE md5(i.artifact_path)=md5(mapping.index_file_path)
                    AND i.artifact_path=mapping.index_file_path)
            RETURNING mapping.id, mapping.index_file_path, mapping.data_file_path, mapping.generation
        ),
        removed_paths AS (
            SELECT index_file_path, min(data_file_path) AS data_file_path,
                   max(generation) AS generation, count(*) AS removed_count
            FROM removed GROUP BY index_file_path
        ),
        surviving_paths AS (
            SELECT DISTINCT owner.index_file_path
            FROM index_file_mappings AS owner
            JOIN removed_paths AS path ON md5(owner.index_file_path)=md5(path.index_file_path)
                AND owner.index_file_path = path.index_file_path
            LEFT JOIN removed AS deleted ON owner.id = deleted.id
            WHERE deleted.id IS NULL
        )
        SELECT path.index_file_path, path.data_file_path, path.generation, path.removed_count,
               survivor.index_file_path IS NULL AS can_delete
        FROM removed_paths AS path
        LEFT JOIN surviving_paths AS survivor USING (index_file_path)
        """;

    JdbcIndexGcStore(DataSource dataSource) {
        super(dataSource);
    }

    List<NativeRetiredPublication> pollNativeRetiredPublications(String tenantId, Instant cutoff, int limit) {
        try (var connection = dataSource().getConnection()) {
            return JdbcNativeIndexRetiredOutputs.poll(connection, tenantId, cutoff, limit);
        } catch (SQLException failure) {
            throw new MetastoreException("Failed to discover retired Native index publications", failure);
        }
    }

    boolean reserveNativeRetirementAttempt(NativeRetiredPublication publication, Runnable requireCurrent) {
        return nativeRetirementTransaction(requireCurrent,
                connection -> JdbcNativeIndexRetiredOutputs.reserveAttempt(connection, publication, requireCurrent));
    }

    Optional<List<NativeRetiredOutput>> readPendingNativeOutputs(NativeRetiredPublication publication,
            int limit, Runnable requireCurrent) {
        return nativeRetirementTransaction(requireCurrent,
                connection -> JdbcNativeIndexRetiredOutputs.readPendingPage(connection, publication, limit));
    }

    boolean reserveNativeOutputReclaim(NativeRetiredPublication publication, int limit,
            List<NativeRetiredOutput> outputs, Runnable requireCurrent) {
        return nativeRetirementTransaction(requireCurrent,
                connection -> JdbcNativeIndexRetiredOutputs.reserveOutputPage(
                        connection, publication, limit, outputs, requireCurrent));
    }

    boolean recordNativeOutputAbsence(NativeRetiredPublication publication, int limit,
            List<NativeOutputAbsence> observations, Instant now, Runnable requireCurrent) {
        return nativeRetirementTransaction(requireCurrent,
                connection -> JdbcNativeIndexRetiredOutputs.recordPendingPage(
                        connection, publication, limit, observations, now, requireCurrent));
    }

    boolean sealNativeRetirement(NativeRetiredPublication publication, Instant now, Runnable requireCurrent) {
        return nativeRetirementTransaction(requireCurrent,
                connection -> JdbcNativeIndexRetiredOutputs.sealRetirement(
                        connection, publication, now, requireCurrent));
    }

    @FunctionalInterface
    private interface NativeRetirementOperation<T> {
        T apply(Connection connection) throws SQLException;
    }

    private <T> T nativeRetirementTransaction(Runnable requireCurrent, NativeRetirementOperation<T> operation) {
        requireCurrent.run();
        try (var connection = dataSource().getConnection()) {
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            try {
                var result = operation.apply(connection);
                requireCurrent.run();
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackFailure) {
                    failure.addSuppressed(rollbackFailure);
                }
                throw failure;
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Native index retirement transaction failed", failure);
        }
    }

    // --- Orphan marking ---

    void markOrphanedByDataFiles(String indexId, List<String> dataFilePaths) {
        if (dataFilePaths.isEmpty()) {
            return;
        }
        for (int offset = 0; offset < dataFilePaths.size(); offset += BATCH_PARTITION_SIZE) {
            List<String> batch = dataFilePaths.subList(
                    offset, Math.min(offset + BATCH_PARTITION_SIZE, dataFilePaths.size()));
            try (var connection = dataSource().getConnection();
                    var paths = JdbcArraySelection.create(connection, batch);
                    var statement = connection.prepareStatement(
                            "UPDATE index_file_mappings SET last_verified_at=0 "
                                    + "WHERE index_id=? AND data_file_path = ANY (?)")) {
                statement.setString(1, indexId);
                statement.setArray(2, paths.array());
                statement.executeUpdate();
            } catch (SQLException failure) {
                throw new MetastoreException("Orphan marking failed", failure);
            }
        }
    }

    // --- Stale file mappings ---

    StaleMappingPage loadStaleMappingPage(long olderThanMillis, Instant createdBefore, int limit) {
        if (limit <= 0) throw new IllegalArgumentException("limit must be positive");
        var cursor = executeQuery("""
                SELECT revision,last_mapping_id,upper_mapping_id
                FROM index_mapping_maintenance_cursor WHERE singleton
                """, ps -> {}, rows -> {
                    if (!rows.next()) throw new IllegalStateException("Index mapping maintenance cursor is missing");
                    return new MappingCursor(rows.getLong(1), rows.getLong(2), rows.getLong(3));
                });
        long upper = cursor.upperMappingId() == 0
                ? executeQuery("SELECT COALESCE(MAX(id),0) FROM index_file_mappings", ps -> {}, rows -> {
                    rows.next();
                    return rows.getLong(1);
                }) : cursor.upperMappingId();
        // Limit physical keyset rows before evaluating the existing eligibility predicates.
        // A page with no stale candidates still advances the cursor.
        return executeQuery("""
                SELECT page.*, (last_verified_at < ? AND created_at < ?) AS stale_candidate
                FROM (
                    SELECT * FROM index_file_mappings WHERE id > ? AND id <= ? ORDER BY id LIMIT ?
                ) page ORDER BY id
                """, ps -> {
                    ps.setLong(1, olderThanMillis);
                    ps.setTimestamp(2, Timestamp.from(createdBefore));
                    ps.setLong(3, cursor.lastMappingId());
                    ps.setLong(4, upper);
                    ps.setInt(5, limit);
                }, rows -> {
                    int visited = 0;
                    long last = cursor.lastMappingId();
                    List<IndexFileMapping> candidates = new ArrayList<>();
                    while (rows.next()) {
                        visited++;
                        last = rows.getLong("id");
                        if (rows.getBoolean("stale_candidate")) candidates.add(IndexMetadataMapper.mapMapping(rows));
                    }
                    return new StaleMappingPage(cursor.revision(), upper, last, visited, candidates,
                            visited < limit || last == upper);
                });
    }

    boolean completeStaleMappingPage(StaleMappingPage page) {
        return executeUpdateCount("""
                UPDATE index_mapping_maintenance_cursor
                SET revision=revision+1,last_mapping_id=?,upper_mapping_id=?
                WHERE singleton AND revision=?
                """, ps -> {
                    ps.setLong(1, page.exhausted() ? 0 : page.lastVisitedId());
                    ps.setLong(2, page.exhausted() ? 0 : page.upperMappingId());
                    ps.setLong(3, page.revision());
                }) == 1;
    }

    private record MappingCursor(long revision, long lastMappingId, long upperMappingId) {}

    OrphanRemoval removeOrphanMappings(String indexId, IndexState state, int generation,
                                      List<IndexFileMapping> mappings) {
        if (mappings.isEmpty()) return new OrphanRemoval(0, Set.of());
        if (state == IndexState.BUILDING || mappings.stream().anyMatch(mapping ->
                !indexId.equals(mapping.indexId()) || mapping.generation() >= generation - 1)) {
            throw new IllegalArgumentException("Orphan cleanup requires one index and obsolete generations");
        }
        try (var connection = dataSource().getConnection()) {
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            try {
                var removed = lockOrphanOwner(connection, indexId, state, generation)
                        ? retireObservedMappings(connection, indexId, mappings) : new OrphanRemoval(0, Set.of());
                connection.commit();
                return removed;
            } catch (SQLException | RuntimeException failure) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackFailure) {
                    failure.addSuppressed(rollbackFailure);
                }
                throw failure;
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Failed to remove obsolete mappings for index=" + indexId, failure);
        }
    }

    private static boolean lockOrphanOwner(Connection connection, String indexId, IndexState state,
                                           int generation) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT index_id FROM index_descriptors
                WHERE index_id = ? AND state = ? AND generation = ?
                FOR UPDATE
                """)) {
            statement.setString(1, indexId);
            statement.setString(2, state.name());
            statement.setInt(3, generation);
            try (var rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    /** Caller owns the descriptor/generation fence and transaction; all path retirement uses this handoff. */
    static OrphanRemoval retireObservedMappings(Connection connection, String indexId,
            List<IndexFileMapping> mappings) throws SQLException {
        if (mappings.isEmpty()) return new OrphanRemoval(0, Set.of());
        JdbcMappedArtifactRetirementStore.lockPaths(connection,
                mappings.stream().map(IndexFileMapping::indexFilePath).distinct().sorted().toList());
        int removed = 0;
        Set<String> unreferenced = new LinkedHashSet<>();
        // Prepare once for all cohorts. Each statement snapshot sees earlier removals in this transaction.
        try (var statement = connection.prepareStatement(REMOVE_ORPHAN_MAPPINGS)) {
            for (int offset = 0; offset < mappings.size(); offset += BATCH_PARTITION_SIZE) {
                var batch = mappings.subList(offset, Math.min(offset + BATCH_PARTITION_SIZE, mappings.size()));
                var result = removeOrphanBatch(connection, statement, indexId, batch);
                removed += result.mappingsRemoved();
                JdbcMappedArtifactRetirementStore.record(connection, indexId, result.paths());
                result.paths().stream().map(RetiredPath::artifactPath).forEach(unreferenced::add);
            }
        }
        return new OrphanRemoval(removed, unreferenced);
    }

    private static BatchRemoval removeOrphanBatch(Connection connection, PreparedStatement statement,
            String indexId, List<IndexFileMapping> candidates) throws SQLException {
        int size = candidates.size();
        String[] dataPaths = new String[size];
        String[] indexPaths = new String[size];
        Integer[] generations = new Integer[size];
        Long[] verifiedAt = new Long[size];
        Timestamp[] createdAt = new Timestamp[size];
        for (int offset = 0; offset < size; offset++) {
            var candidate = candidates.get(offset);
            dataPaths[offset] = candidate.dataFilePath();
            indexPaths[offset] = candidate.indexFilePath();
            generations[offset] = candidate.generation();
            verifiedAt[offset] = candidate.lastVerifiedAt();
            createdAt[offset] = Timestamp.from(candidate.createdAt());
        }
        try (var data = JdbcArraySelection.create(connection, "text", dataPaths);
                var paths = JdbcArraySelection.create(connection, "text", indexPaths);
                var generation = JdbcArraySelection.create(connection, "integer", generations);
                var verified = JdbcArraySelection.create(connection, "bigint", verifiedAt);
                var created = JdbcArraySelection.create(connection, "timestamp", createdAt)) {
            statement.setArray(1, data.array());
            statement.setArray(2, paths.array());
            statement.setArray(3, generation.array());
            statement.setArray(4, verified.array());
            statement.setArray(5, created.array());
            statement.setString(6, indexId);
            return readOrphanRemoval(statement);
        }
    }

    private static BatchRemoval readOrphanRemoval(PreparedStatement statement) throws SQLException {
        // The data-modifying CTE and its SELECT share a snapshot. The query excludes the exact removed IDs.
        try (var rows = statement.executeQuery()) {
            int removed = 0;
            List<RetiredPath> unreferenced = new ArrayList<>();
            while (rows.next()) {
                removed += rows.getInt("removed_count");
                if (rows.getBoolean("can_delete")) {
                    unreferenced.add(new RetiredPath(rows.getString("index_file_path"),
                            rows.getString("data_file_path"), rows.getInt("generation")));
                }
            }
            return new BatchRemoval(removed, unreferenced);
        }
    }

    private record BatchRemoval(int mappingsRemoved, List<RetiredPath> paths) {}

    // --- Cache events ---

    void insertCacheEvent(String eventType, String indexId,
                          String catalog, String schema, String table, Instant now) {
        String sql = "INSERT INTO index_cache_events "
                + "(event_type, index_id, catalog_name, schema_name, table_name, created_at) "
                + "VALUES (?,?,?,?,?,?)";
        executeUpdate(sql, ps -> {
            ps.setString(1, eventType);
            ps.setString(2, indexId);
            ps.setString(3, catalog);
            ps.setString(4, schema);
            ps.setString(5, table);
            ps.setTimestamp(6, Timestamp.from(now));
        });
    }

    List<CacheEvent> pollCacheEvents(long afterEventId, int limit) {
        String sql = "SELECT event_id, event_type, index_id, catalog_name, schema_name, "
                + "table_name, created_at "
                + "FROM index_cache_events WHERE event_id > ? ORDER BY event_id LIMIT ?";
        return executeQuery(sql, ps -> {
            ps.setLong(1, afterEventId);
            ps.setInt(2, limit);
        }, rs -> {
            List<CacheEvent> events = new ArrayList<>();
            while (rs.next()) {
                events.add(new CacheEvent(
                        rs.getLong("event_id"),
                        rs.getString("event_type"),
                        rs.getString("index_id"),
                        rs.getString("catalog_name"),
                        rs.getString("schema_name"),
                        rs.getString("table_name"),
                        rs.getTimestamp("created_at").toInstant()));
            }
            return events;
        });
    }

}
