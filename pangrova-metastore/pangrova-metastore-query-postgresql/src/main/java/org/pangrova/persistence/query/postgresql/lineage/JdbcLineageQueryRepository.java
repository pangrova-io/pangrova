package org.pangrova.persistence.query.postgresql.lineage;

import org.pangrova.persistence.query.api.lineage.LineageQueryRepository;
import org.pangrova.query.api.lineage.QueryLineageFact;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** PostgreSQL-backed read access to the durable lineage outbox for client-facing queries. */
public final class JdbcLineageQueryRepository implements LineageQueryRepository {
    private static final int MAX_LIMIT = 100;
    private final DataSource dataSource;

    public JdbcLineageQueryRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    @Override
    public Optional<QueryLineageFact> findByQueryId(String namespace, String queryId) {
        requireNamespace(namespace);
        requireNonBlank(queryId, "queryId");
        return transaction(connection -> {
            try (PreparedStatement select = connection.prepareStatement("""
                    SELECT payload::text FROM query_lineage_outbox
                    WHERE namespace = ? AND query_id = ? AND category = 'TERMINAL'
                    """)) {
                select.setString(1, namespace);
                select.setString(2, queryId);
                try (ResultSet rows = select.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    return Optional.of(QueryLineageFactSql.decode(rows.getString(1)));
                }
            }
        });
    }

    @Override
    public List<QueryLineageFact> findBySourceDataset(String namespace, String datasetName,
            String tenantId, String principal, int limit) {
        return findByDatasetRole(namespace, datasetName, tenantId, principal, limit, "inputs");
    }

    @Override
    public List<QueryLineageFact> findByTargetDataset(String namespace, String datasetName,
            String tenantId, String principal, int limit) {
        return findByDatasetRole(namespace, datasetName, tenantId, principal, limit, "outputs");
    }

    private List<QueryLineageFact> findByDatasetRole(String namespace, String datasetName,
            String tenantId, String principal, int limit, String role) {
        requireNamespace(namespace);
        requireNonBlank(datasetName, "datasetName");
        requireNonBlank(tenantId, "tenantId");
        requireNonBlank(principal, "principal");
        if (limit <= 0 || limit > MAX_LIMIT) {
            throw new IllegalArgumentException("Lineage query limit must be within (0, " + MAX_LIMIT + "]");
        }
        return transaction(connection -> {
            try (PreparedStatement select = connection.prepareStatement("""
                    SELECT lineage.payload::text FROM query_lineage_outbox lineage
                    WHERE lineage.namespace = ? AND lineage.category = 'TERMINAL'
                      AND lineage.payload->'lineage'->? @> jsonb_build_array(jsonb_build_object('name', ?::text))
                      AND EXISTS (
                        SELECT 1 FROM query_audit_records audit
                        WHERE audit.query_id = lineage.query_id AND audit.tenant_id = ? AND audit.user_id = ?)
                    ORDER BY lineage.created_at_ms DESC, lineage.event_id DESC
                    LIMIT ?
                    """)) {
                select.setString(1, namespace);
                select.setString(2, role);
                select.setString(3, datasetName);
                select.setString(4, tenantId);
                select.setString(5, principal);
                select.setInt(6, limit);
                try (ResultSet rows = select.executeQuery()) {
                    var results = new ArrayList<QueryLineageFact>();
                    while (rows.next()) {
                        results.add(QueryLineageFactSql.decode(rows.getString(1)));
                    }
                    return results;
                }
            }
        });
    }

    private static void requireNamespace(String namespace) {
        if (namespace == null || namespace.isBlank() || namespace.indexOf(0) >= 0) {
            throw new IllegalArgumentException("Lineage query requires a valid namespace");
        }
    }

    private static void requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Lineage query requires a non-blank " + name);
        }
    }

    private <T> T transaction(SqlOperation<T> operation) {
        try (Connection connection = dataSource.getConnection()) {
            return operation.execute(connection);
        } catch (SQLException failure) {
            throw new RuntimeException("Lineage query failed", failure);
        }
    }

    @FunctionalInterface
    private interface SqlOperation<T> {
        T execute(Connection connection) throws SQLException;
    }
}
