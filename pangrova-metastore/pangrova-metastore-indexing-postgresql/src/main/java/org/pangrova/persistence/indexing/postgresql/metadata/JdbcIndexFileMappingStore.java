package org.pangrova.persistence.indexing.postgresql.metadata;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.persistence.catalog.api.exception.MetastoreException;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexFileSelection;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.pangrova.persistence.indexing.postgresql.metadata.IndexMetadataMapper.bindMapping;

/**
 * JDBC operations for {@link IndexFileMapping} CRUD and queries.
 */
final class JdbcIndexFileMappingStore extends JdbcIndexMetadataStoreBase {

    JdbcIndexFileMappingStore(DataSource dataSource) {
        super(dataSource);
    }

    void batchRegisterIndexFiles(String attemptOwner, List<IndexFileMapping> mappings) {
        List<IndexFileMapping> batch = List.copyOf(mappings);
        if (batch.isEmpty()) {
            return;
        }
        validateBatch(batch);
        executeBatchInsert(attemptOwner, batch);
    }

    long copyIndexGenerationMappings(
            String indexId,
            int sourceGeneration,
            int targetGeneration,
            List<String> excludedDataFiles) {
        if (targetGeneration != Math.addExact(sourceGeneration, 1)) {
            throw new IllegalArgumentException(
                    "targetGeneration must advance exactly one generation");
        }
        try (Connection connection = dataSource().getConnection()) {
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            try {
                JdbcIndexMappingWriteFence.requireBuildable(connection, indexId, targetGeneration);
                JdbcIndexMappingWriteFence.requirePublishedSource(connection, indexId, sourceGeneration);
                copyMappings(connection, indexId, sourceGeneration, targetGeneration);
                deleteExcludedMappings(
                        connection, indexId, targetGeneration,
                        excludedDataFiles == null ? List.of() : excludedDataFiles);
                long copied = countMappings(connection, indexId, targetGeneration);
                connection.commit();
                return copied;
            } catch (SQLException | RuntimeException failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Copy index generation mappings failed", failure);
        }
    }

    private static void copyMappings(
            Connection connection, String indexId,
            int sourceGeneration, int targetGeneration) throws SQLException {
        String sql = "INSERT INTO index_file_mappings "
                + "(index_id,data_file_path,index_file_path,row_count,index_size_bytes,"
                + "checksum,generation,snapshot_token,sequence_num,last_verified_at,created_at) "
                + "SELECT index_id,data_file_path,index_file_path,row_count,index_size_bytes,"
                + "checksum,?,snapshot_token,sequence_num,last_verified_at,created_at "
                + "FROM index_file_mappings WHERE index_id=? AND generation=?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, targetGeneration);
            statement.setString(2, indexId);
            statement.setInt(3, sourceGeneration);
            statement.executeUpdate();
        }
    }

    private static void deleteExcludedMappings(
            Connection connection, String indexId, int generation,
            List<String> excludedDataFiles) throws SQLException {
        for (int offset = 0; offset < excludedDataFiles.size(); offset += BATCH_PARTITION_SIZE) {
            List<String> batch = excludedDataFiles.subList(
                    offset, Math.min(offset + BATCH_PARTITION_SIZE, excludedDataFiles.size()));
            try (var paths = JdbcArraySelection.create(connection, batch);
                    var statement = connection.prepareStatement(
                            "DELETE FROM index_file_mappings WHERE index_id=? AND generation=? "
                                    + "AND data_file_path = ANY (?)")) {
                statement.setString(1, indexId);
                statement.setInt(2, generation);
                statement.setArray(3, paths.array());
                statement.executeUpdate();
            }
        }
    }

    private static long countMappings(
            Connection connection, String indexId, int generation) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT COUNT(*) FROM index_file_mappings WHERE index_id=? AND generation=?")) {
            statement.setString(1, indexId);
            statement.setInt(2, generation);
            try (java.sql.ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getLong(1);
            }
        }
    }

    private static void validateBatch(List<IndexFileMapping> mappings) {
        String expectedIndexId = mappings.get(0).indexId();
        int expectedGeneration = mappings.get(0).generation();
        for (IndexFileMapping m : mappings) {
            if (!m.indexId().equals(expectedIndexId) || m.generation() != expectedGeneration) {
                throw new IllegalArgumentException(
                        "All mappings must belong to the same index and generation, found '"
                                + expectedIndexId + "' and '" + m.indexId() + "'");
            }
        }
    }

    private void executeBatchInsert(String attemptOwner, List<IndexFileMapping> mappings) {
        String sql = "INSERT INTO index_file_mappings "
                + "(index_id, data_file_path, index_file_path, row_count, index_size_bytes, "
                + "checksum, generation, snapshot_token, sequence_num, last_verified_at, created_at) "
                + "VALUES (?,?,?,?,?,?,?,?,?,?,?)";
        try (Connection connection = dataSource().getConnection()) {
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            try {
                IndexFileMapping first = mappings.get(0);
                JdbcIndexMappingWriteFence.requireBuildable(connection, first.indexId(), first.generation());
                JdbcIndexMappingWriteFence.requireCurrentAttempt(
                        connection, first.indexId(), first.generation(), attemptOwner);
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    for (IndexFileMapping mapping : mappings) {
                        JdbcScalarArtifactIntentStore.transferToMapping(connection, attemptOwner, mapping);
                        bindMapping(statement, mapping);
                        statement.addBatch();
                    }
                    statement.executeBatch();
                }
                connection.commit();
            } catch (SQLException | RuntimeException failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Batch register index files failed", failure);
        }
    }

    List<IndexFileMapping> getIndexFileMappings(String indexId) {
        String sql = "SELECT * FROM index_file_mappings WHERE index_id=?";
        return executeQuery(sql, ps -> ps.setString(1, indexId),
                IndexMetadataMapper::mapMappingList);
    }

    Set<String> getIndexedDataFilePaths(String indexId, int generation) {
        String sql = "SELECT data_file_path FROM index_file_mappings WHERE index_id=? AND generation=?";
        return executeQuery(sql, statement -> {
            statement.setString(1, indexId);
            statement.setInt(2, generation);
        }, rows -> {
            Set<String> paths = new HashSet<>();
            while (rows.next()) {
                paths.add(rows.getString(1));
            }
            return Set.copyOf(paths);
        });
    }

    Map<String, Map<String, IndexFileMapping>> batchGetIndexArtifacts(
            Map<String, IndexFileSelection> selections,
            List<String> dataFilePaths) {
        if (selections.isEmpty() || dataFilePaths.isEmpty()) {
            return Map.of();
        }
        Map<String, Map<String, IndexFileMapping>> result = new HashMap<>();
        List<String> distinctPaths = dataFilePaths.stream().distinct().toList();
        try (Connection connection = dataSource().getConnection()) {
            connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            connection.setAutoCommit(false);
            try {
                selectArtifacts(connection, selections, distinctPaths, result);
                connection.commit();
            } catch (SQLException | RuntimeException failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Index artifact selection failed", failure);
        }
        result.replaceAll((id, files) -> Map.copyOf(files));
        return Map.copyOf(result);
    }

    private static void selectArtifacts(Connection connection, Map<String, IndexFileSelection> selections,
            List<String> distinctPaths, Map<String, Map<String, IndexFileMapping>> result) throws SQLException {
        try (var ids = JdbcArraySelection.create(connection, List.copyOf(selections.keySet()));
                var statement = connection.prepareStatement("""
                        SELECT m.*, g.source_snapshot, g.source_id, g.artifact_type,
                               g.scalar_source_owner_identity, g.scalar_source_authority_sha256,
                               r.provider, r.scope_sha256, r.object_key, r.version_id, r.size_bytes,
                               r.tenant_id, r.catalog_name, r.schema_name, r.catalog_incarnation, r.catalog_revision
                        FROM index_file_mappings m
                        JOIN index_generation_manifests g USING (index_id, generation)
                        JOIN index_descriptors d ON d.index_id=m.index_id
                        LEFT JOIN scalar_index_object_revisions r
                          ON r.artifact_digest=encode(sha256(convert_to(m.index_file_path,'UTF8')),'hex')
                         AND r.artifact_path=m.index_file_path AND r.released_at IS NULL AND r.version_id IS NOT NULL
                         AND r.index_id=m.index_id AND r.descriptor_ref=d.index_id AND r.generation<=m.generation
                         AND ((r.provider='S3' AND m.data_file_path LIKE 's3://%' AND r.artifact_path LIKE 's3://%')
                           OR (r.provider='OSS' AND m.data_file_path LIKE 'oss://%' AND r.artifact_path LIKE 'oss://%'))
                         AND r.data_file_path=m.data_file_path AND r.size_bytes=m.index_size_bytes
                         AND r.sha256=lower(m.checksum) AND r.tenant_id=d.tenant_id AND r.catalog_name=d.catalog_name
                         AND r.schema_name=d.schema_name AND r.table_name=d.table_name
                         AND d.generation=m.generation AND d.state='READY' AND d.index_type=g.artifact_type
                        WHERE g.state = 'ACTIVE' AND g.format_id COLLATE "C" = ? AND g.format_major = ?
                          AND g.format_minor = ? AND g.schema_sha256 COLLATE "C" = ?
                          AND g.writer_build_id COLLATE "C" = ?
                          AND m.index_id = ANY (?) AND m.data_file_path = ANY (?)
                        """)) {
            var format = IndexGenerationFormat.currentScalar();
            statement.setString(1, format.formatId());
            statement.setInt(2, format.majorVersion());
            statement.setInt(3, format.minorVersion());
            statement.setString(4, format.schemaSha256());
            statement.setString(5, format.writerBuildId());
            statement.setArray(6, ids.array());
            Map<String, Boolean> qualifiedHeaders = new HashMap<>();
            for (int offset = 0; offset < distinctPaths.size(); offset += BATCH_PARTITION_SIZE) {
                int end = Math.min(offset + BATCH_PARTITION_SIZE, distinctPaths.size());
                try (var paths = JdbcArraySelection.create(connection, distinctPaths.subList(offset, end))) {
                    statement.setArray(7, paths.array());
                    try (var rows = statement.executeQuery()) {
                        collectArtifactResults(rows, selections, qualifiedHeaders, result);
                    }
                }
            }
        }
    }

    private static void collectArtifactResults(
            java.sql.ResultSet rows,
            Map<String, IndexFileSelection> selections, Map<String, Boolean> qualifiedHeaders,
            Map<String, Map<String, IndexFileMapping>> result) throws SQLException {
        while (rows.next()) {
            String indexId = rows.getString("index_id");
            IndexFileSelection selection = selections.get(indexId);
            if (selection == null || !selection.matchesQualifiedPublication(
                    rows.getInt("generation"), rows.getString("source_snapshot"),
                    rows.getString("source_id"), rows.getString("artifact_type"))) {
                continue;
            }
            Boolean qualified = qualifiedHeaders.get(indexId);
            if (qualified == null) {
                qualified = IndexMetadataMapper.qualifiesScalarAuthority(rows);
                qualifiedHeaders.put(indexId, qualified);
            }
            if (!qualified) continue;
            IndexFileMapping mapping = IndexMetadataMapper.mapMapping(rows);
            if (org.pangrova.common.file.StorageObjectScope.remoteProvider(mapping.indexFilePath()).isPresent()) {
                if (!matchesDeployment(rows, selection)) continue;
                var scope = selection.objectScope().orElseThrow();
                var original = ExactObjectRevision.restore(rows.getString("provider"), rows.getString("scope_sha256"),
                        rows.getString("object_key"), rows.getString("version_id"), rows.getLong("size_bytes"));
                mapping = new IndexFileMapping(mapping.indexId(), mapping.dataFilePath(), mapping.indexFilePath(),
                        mapping.rowCount(), mapping.indexSizeBytes(), mapping.checksum(), mapping.generation(),
                        mapping.snapshotToken(), mapping.sequenceNum(), mapping.createdAt(), mapping.lastVerifiedAt(),
                        original, scope.incarnation(), scope.revision());
            }
            result.computeIfAbsent(indexId, ignored -> new HashMap<>()).put(mapping.dataFilePath(), mapping);
        }
    }

    private static boolean matchesDeployment(java.sql.ResultSet rows, IndexFileSelection selection)
            throws SQLException {
        if (selection.objectScope().isEmpty() || rows.getString("version_id") == null) return false;
        var scope = selection.objectScope().orElseThrow();
        return scope.tenant().equals(rows.getString("tenant_id"))
                && scope.catalog().equals(rows.getString("catalog_name"))
                && scope.schema().equals(rows.getString("schema_name"))
                && scope.incarnation().equals(rows.getString("catalog_incarnation"))
                && scope.revision() == rows.getLong("catalog_revision");
    }

    void removeIndexFileMapping(String indexId, String dataFilePath) {
        executeUpdate("DELETE FROM index_file_mappings WHERE index_id=? AND data_file_path=?",
                ps -> {
                    ps.setString(1, indexId);
                    ps.setString(2, dataFilePath);
                });
    }

    void updateLastVerifiedAt(String indexId, String dataFilePath, long timestamp) {
        executeUpdate("UPDATE index_file_mappings SET last_verified_at=? "
                        + "WHERE index_id=? AND data_file_path=?",
                ps -> {
                    ps.setLong(1, timestamp);
                    ps.setString(2, indexId);
                    ps.setString(3, dataFilePath);
                });
    }

    void deleteFileMappingsByGeneration(String indexId, int maxGeneration) {
        executeUpdate("DELETE FROM index_file_mappings WHERE index_id=? AND generation<=?",
                ps -> {
                    ps.setString(1, indexId);
                    ps.setInt(2, maxGeneration);
                });
    }
}
