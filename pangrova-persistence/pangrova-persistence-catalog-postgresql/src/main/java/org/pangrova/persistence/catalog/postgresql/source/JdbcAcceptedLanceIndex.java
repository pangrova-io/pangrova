package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

/** Existing accepted mutation evidence, selected inside the caller's fenced catalog transaction. */
final class JdbcAcceptedLanceIndex {
    private final int fieldId;
    private final String field;
    private final byte[] request;
    private final byte[] observation;

    private JdbcAcceptedLanceIndex(int fieldId, String field, byte[] request, byte[] observation) {
        this.fieldId = fieldId;
        this.field = field;
        this.request = request;
        this.observation = observation;
    }

    int fieldId() { return fieldId; }

    boolean isResidual() { return LanceScalarIndexEvidence.isResidualObservation(observation); }

    LanceScalarIndexEvidence.AcceptedCoverage coverage(AcceptedSourceSnapshot source, boolean residual) {
        return residual
                ? LanceScalarIndexEvidence.acceptedResidualCoverage(source, fieldId, field, request, observation)
                : LanceScalarIndexEvidence.acceptedCompleteCoverage(source, fieldId, field, request, observation);
    }

    /** A rewrite picks the one observed field of the original publication, never a user-supplied index name. */
    static Optional<JdbcAcceptedLanceIndex> find(Connection connection, SourceTableKey key,
            AcceptedSourceSnapshot source, Optional<String> field, String operation) throws SQLException {
        if (!source.tenant().equals(key.tenant()) || !source.datasetUri().startsWith("s3://")) {
            throw new IllegalArgumentException("Observed Lance index requires its original S3 publication");
        }
        try (var statement = connection.prepareStatement("""
                SELECT i.field_id,i.source_name,m.index_observation_request,m.index_observation_response
                FROM managed_source_mutation_intents i
                JOIN managed_source_mutation_preparations m USING(execution_id)
                JOIN managed_source_publications p ON p.fingerprint=m.fingerprint AND p.execution_id=i.execution_id
                WHERE p.fingerprint=? AND p.state='ACCEPTED' AND i.operation=?
                  AND i.tenant_id=? AND i.schema_name=? AND i.table_name=?
                  AND i.source_name=COALESCE(?, i.source_name)
                  AND i.table_id=? AND i.target_version=? AND m.index_observation_response IS NOT NULL
                """)) {
            statement.setString(1, source.membershipId());
            statement.setString(2, operation);
            statement.setString(3, key.tenant());
            statement.setString(4, key.table().schema());
            statement.setString(5, key.table().table());
            statement.setString(6, field.orElse(null));
            statement.setString(7, source.tableId());
            statement.setLong(8, source.version());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                int id = rows.getInt(1);
                if (rows.wasNull() || id < 0) throw new IllegalStateException("Invalid original observed index field");
                var original = new JdbcAcceptedLanceIndex(id, rows.getString(2), rows.getBytes(3), rows.getBytes(4));
                if (rows.next()) throw new IllegalStateException("Ambiguous original observed index publication");
                return Optional.of(original);
            }
        }
    }
}
