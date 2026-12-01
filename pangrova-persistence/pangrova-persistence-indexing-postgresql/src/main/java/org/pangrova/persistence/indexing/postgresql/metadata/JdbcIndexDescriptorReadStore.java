package org.pangrova.persistence.indexing.postgresql.metadata;

import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.PublishedIndexCandidate;

import org.pangrova.persistence.catalog.api.exception.MetastoreException;
import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.pangrova.persistence.indexing.postgresql.metadata.IndexMetadataMapper.mapDescriptor;

/** Read-only descriptor queries shared by index scheduling and maintenance. */
final class JdbcIndexDescriptorReadStore extends JdbcIndexMetadataStoreBase {

    JdbcIndexDescriptorReadStore(DataSource dataSource) {
        super(dataSource);
    }

    List<IndexDescriptor> findIndexesByState(IndexState state) {
        String sql = "SELECT * FROM index_descriptors WHERE state=?";
        return executeQuery(sql, ps -> ps.setString(1, state.name()),
                IndexMetadataMapper::mapDescriptorList);
    }

    Map<String, IndexDescriptor> findIndexesByIds(List<String> indexIds) {
        if (indexIds.isEmpty()) {
            return Map.of();
        }
        try (var connection = dataSource().getConnection();
                var ids = JdbcArraySelection.create(connection, indexIds);
                var statement = connection.prepareStatement(
                        "SELECT * FROM index_descriptors WHERE index_id = ANY (?)")) {
            statement.setArray(1, ids.array());
            try (var rows = statement.executeQuery()) {
                Map<String, IndexDescriptor> result = new HashMap<>();
                while (rows.next()) {
                    IndexDescriptor descriptor = mapDescriptor(rows);
                    result.put(descriptor.indexId(), descriptor);
                }
                return result;
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Index descriptor selection failed", failure);
        }
    }

    List<PublishedIndexCandidate> findPublishedIndexCandidates(
            String tenantId, String catalog, String schema, String table,
            String sourceSnapshot, List<String> columns) {
        if (sourceSnapshot == null || sourceSnapshot.isBlank() || columns.isEmpty()) {
            return List.of();
        }
        try (var connection = dataSource().getConnection();
                var selection = JdbcArraySelection.create(connection, columns);
                var statement = connection.prepareStatement("""
                        SELECT d.*, m.source_id, m.source_snapshot, m.artifact_type,
                               m.format_id, m.format_major, m.format_minor, m.schema_sha256, m.writer_build_id,
                               m.scalar_source_owner_identity, m.scalar_source_authority_sha256
                        FROM index_descriptors d
                        JOIN index_generation_manifests m ON m.index_id=d.index_id
                        AND m.generation=d.generation AND m.state='ACTIVE'
                        WHERE d.tenant_id=? AND d.catalog_name=? AND d.schema_name=? AND d.table_name=?
                        AND d.state='READY' AND d.last_indexed_snapshot_id=? AND m.source_snapshot=?
                        AND jsonb_exists_any(d.column_names, ?)
                        """)) {
            statement.setString(1, tenantId);
            statement.setString(2, catalog);
            statement.setString(3, schema);
            statement.setString(4, table);
            statement.setString(5, sourceSnapshot);
            statement.setString(6, sourceSnapshot);
            statement.setArray(7, selection.array());
            try (var rows = statement.executeQuery()) {
                var candidates = new ArrayList<PublishedIndexCandidate>();
                while (rows.next()) {
                    var index = mapDescriptor(rows);
                    if ((index.indexType().requiresNativeArtifact()
                            || IndexMetadataMapper.qualifiesScalarPublication(rows, index.indexType()))
                            && index.columnNames().stream().anyMatch(columns::contains)) {
                        var format = new IndexGenerationFormat(rows.getString("format_id"),
                                rows.getInt("format_major"), rows.getInt("format_minor"),
                                rows.getString("schema_sha256"), rows.getString("writer_build_id"));
                        candidates.add(new PublishedIndexCandidate(index, rows.getString("source_id"),
                                rows.getString("source_snapshot"), rows.getString("artifact_type"), format));
                    }
                }
                return List.copyOf(candidates);
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Exact published index candidate selection failed", failure);
        }
    }
}
