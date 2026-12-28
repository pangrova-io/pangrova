package org.pangrova.persistence.query.postgresql.lineage;

import org.pangrova.persistence.query.api.lineage.LineageQueryRepository;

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
    private static final String OWNED_TERMINALS = """
            SELECT lineage.namespace, lineage.query_id, lineage.event_id, lineage.category, lineage.created_at_ms,
                   audit.tenant_id, audit.user_id, lineage.payload::text AS payload
              FROM query_lineage_outbox lineage
              JOIN query_audit_records audit ON audit.query_id = lineage.query_id
             WHERE lineage.namespace = ? AND audit.tenant_id = ? AND audit.user_id = ?
               AND lineage.category = 'TERMINAL'
            """;
    private final DataSource dataSource;

    public JdbcLineageQueryRepository(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    @Override
    public Optional<OwnedFact> findByQueryId(Scope caller, String queryId) {
        requireNonBlank(queryId, "queryId");
        return transaction(connection -> {
            try (PreparedStatement select = connection.prepareStatement(
                    OWNED_TERMINALS + " AND lineage.query_id = ?")) {
                bindCaller(select, caller);
                select.setString(4, queryId);
                try (ResultSet rows = select.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                    var selected = readTerminal(rows, caller);
                    if (!queryId.equals(selected.fact().queryId()) || rows.next()) {
                        throw new SQLException("Invalid terminal lineage selection");
                    }
                    return Optional.of(selected);
                }
            }
        });
    }

    @Override
    public List<OwnedFact> findBySourceDataset(Scope caller, String datasetName, int limit) {
        return findByDatasetRole(caller, datasetName, limit, "inputs");
    }

    @Override
    public List<OwnedFact> findByTargetDataset(Scope caller, String datasetName, int limit) {
        return findByDatasetRole(caller, datasetName, limit, "outputs");
    }

    private List<OwnedFact> findByDatasetRole(Scope caller, String datasetName, int limit, String role) {
        requireNonBlank(datasetName, "datasetName");
        if (limit <= 0 || limit > MAX_LIMIT) {
            throw new IllegalArgumentException("Lineage query limit must be within (0, " + MAX_LIMIT + "]");
        }
        return transaction(connection -> {
            try (PreparedStatement select = connection.prepareStatement(OWNED_TERMINALS + """
                      AND lineage.payload->'lineage'->? @> jsonb_build_array(jsonb_build_object('name', ?::text))
                    ORDER BY lineage.created_at_ms DESC, lineage.event_id DESC
                    LIMIT ?
                    """)) {
                bindCaller(select, caller);
                select.setString(4, role);
                select.setString(5, datasetName);
                select.setInt(6, limit);
                try (ResultSet rows = select.executeQuery()) {
                    var results = new ArrayList<OwnedFact>();
                    while (rows.next()) {
                        results.add(readTerminal(rows, caller));
                    }
                    return List.copyOf(results);
                }
            }
        });
    }

    private static void bindCaller(PreparedStatement select, Scope caller) throws SQLException {
        select.setString(1, caller.namespace());
        select.setString(2, caller.tenantId());
        select.setString(3, caller.principal());
    }

    private static OwnedFact readTerminal(ResultSet rows, Scope caller) throws SQLException {
        var owner = new Scope(rows.getString("namespace"), rows.getString("tenant_id"), rows.getString("user_id"));
        if (!caller.equals(owner)) throw new SQLException("Lineage owner mismatch");
        return new OwnedFact(owner, QueryLineageFactSql.readRow(rows));
    }

    private static void requireNonBlank(String value, String name) {
        if (value == null || value.isBlank() || value.indexOf(0) >= 0) {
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
