package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourceRowDeletionIntent;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Issuance;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Request;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Response;
import org.pangrova.protocol.catalog.NativeRowDeletionObservationCodec.QualifiedObservation;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Optional;

/** Original bounded mutation request and response bytes on the existing source-authority transaction. */
final class JdbcSourceMutationPreparations {
    private JdbcSourceMutationPreparations() { }

    record Stored(Issuance issued, String principal, byte[] authorizationScope) {
        Stored {
            authorizationScope = authorizationScope.clone();
        }
        @Override public byte[] authorizationScope() { return authorizationScope.clone(); }
    }

    record RowDeletionStored(Issuance issued, String principal, byte[] authorizationScope) {
        RowDeletionStored {
            authorizationScope = authorizationScope.clone();
        }
        @Override public byte[] authorizationScope() { return authorizationScope.clone(); }
    }

    private record Wire(SourcePrepareInvocation invocation, String principal, byte[] authorizationScope,
            byte[] request, byte[] response, String operation) {}

    static void insert(Connection connection, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, Request request, byte[] scope) throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO managed_source_mutation_preparations(
                    execution_id,fingerprint,invocation_id,principal,authorization_scope,request_bytes,request_sha256,
                    transaction_uuid,timestamp_epoch_nanos)
                VALUES(?,?,?,?,?,?,?,?::uuid,?)
                """)) {
            statement.setString(1, reservation.executionId());
            statement.setString(2, reservation.fingerprint());
            statement.setString(3, invocation.invocationId());
            statement.setString(4, request.principal());
            statement.setBytes(5, scope);
            statement.setBytes(6, request.bytes());
            statement.setBytes(7, invocation.requestSha256());
            statement.setString(8, request.transactionUuid());
            statement.setLong(9, request.timestampEpochNanos());
            statement.executeUpdate();
        }
    }

    static Optional<Stored> read(Connection connection, SourcePublicationReservation reservation,
            SourceSchemaEvolutionIntent intent) throws SQLException {
        var wire = readWire(connection, reservation);
        if (wire.isEmpty()) return Optional.empty();
        var original = wire.orElseThrow();
        if ("DELETE_ROWS".equals(original.operation())) throw new IllegalArgumentException("Expected schema mutation");
        var request = Request.reopenSchema(intent, original.request());
        var issued = new Issuance(reservation, original.invocation(), request,
                joined(original, request), false);
        return Optional.of(new Stored(issued, original.principal(), original.authorizationScope()));
    }

    static Optional<RowDeletionStored> readRowDeletion(Connection connection, SourcePublicationReservation reservation,
            SourceRowDeletionIntent intent) throws SQLException {
        var wire = readWire(connection, reservation);
        if (wire.isEmpty()) return Optional.empty();
        var original = wire.orElseThrow();
        if (!"DELETE_ROWS".equals(original.operation())) throw new IllegalArgumentException("Expected row deletion");
        var request = Request.reopenRow(intent, original.request());
        var issued = new Issuance(reservation, original.invocation(), request, joined(original, request), false);
        return Optional.of(new RowDeletionStored(issued, original.principal(), original.authorizationScope()));
    }

    private static Optional<Response> joined(Wire wire, Request request) {
        return Optional.ofNullable(wire.response()).map(request::reopenResponse);
    }

    private static Optional<Wire> readWire(Connection connection, SourcePublicationReservation reservation)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT m.*, i.worker_endpoint, intent.operation
                FROM managed_source_mutation_preparations m
                JOIN managed_source_prepare_invocations i USING(invocation_id)
                JOIN managed_source_mutation_intents intent ON intent.execution_id=m.execution_id
                WHERE m.execution_id=? FOR UPDATE OF m
                """)) {
            statement.setString(1, reservation.executionId());
            try (var row = statement.executeQuery()) {
                if (!row.next()) return Optional.empty();
                if (!reservation.fingerprint().equals(row.getString("fingerprint"))) {
                    throw new IllegalArgumentException("Mutation candidate differs from original issuance");
                }
                var invocation = new SourcePrepareInvocation(reservation.executionId(), reservation.fingerprint(),
                        row.getString("invocation_id"), 0, "", row.getString("worker_endpoint"),
                        row.getBytes("request_sha256"));
                return Optional.of(new Wire(invocation, row.getString("principal"), row.getBytes("authorization_scope"),
                        row.getBytes("request_bytes"), row.getBytes("response_bytes"), row.getString("operation")));
            }
        }
    }

    static Optional<String> fingerprint(Connection connection, String executionId) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT fingerprint FROM managed_source_mutation_preparations WHERE execution_id=?
                """)) {
            statement.setString(1, executionId);
            try (var row = statement.executeQuery()) {
                return row.next() ? Optional.of(row.getString(1)) : Optional.empty();
            }
        }
    }

    static void join(Connection connection, Issuance original, Response result) throws SQLException {
        var reservation = original.reservation();
        var invocation = original.invocation();
        var response = result.bytes();
        byte[] digest = result.digest();
        JdbcSourcePreparationInvocations.acknowledge(connection, reservation, invocation, digest);
        try (var statement = connection.prepareStatement("""
                UPDATE managed_source_mutation_preparations SET response_bytes=?,response_sha256=?
                WHERE execution_id=? AND invocation_id=? AND (response_bytes IS NULL OR response_bytes=?)
                """)) {
            statement.setBytes(1, response);
            statement.setBytes(2, digest);
            statement.setString(3, reservation.executionId());
            statement.setString(4, invocation.invocationId());
            statement.setBytes(5, response);
            if (statement.executeUpdate() != 1) {
                throw new IllegalArgumentException("Mutation response differs from its original joined SDK result");
            }
        }
    }

    static void retainRowObservation(Connection connection, Issuance original, QualifiedObservation observation)
            throws SQLException {
        var proof = observation.proof();
        try (var statement = connection.prepareStatement("""
                UPDATE managed_source_mutation_preparations
                SET row_observation_request=?,row_observation_response=?,row_observation_sha256=?,
                    row_observed_data_count=?,row_observed_data_sha256=?
                WHERE execution_id=? AND invocation_id=? AND row_observation_sha256 IS NULL
                """)) {
            statement.setBytes(1, observation.requestBytes());
            statement.setBytes(2, observation.responseBytes());
            statement.setBytes(3, observation.responseDigest());
            statement.setLong(4, proof.retainedMembers().size());
            statement.setString(5, proof.retainedMembershipSha256());
            statement.setString(6, original.reservation().executionId());
            statement.setString(7, original.invocation().invocationId());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Original row observation could not be retained");
            }
        }
    }

    static void requireRowObservation(Connection connection, Issuance original, QualifiedObservation observation)
            throws SQLException {
        var proof = observation.proof();
        try (var query = connection.prepareStatement("""
                SELECT row_observation_response,row_observation_sha256,row_observed_data_count,row_observed_data_sha256
                FROM managed_source_mutation_preparations WHERE execution_id=? AND invocation_id=?
                """)) {
            query.setString(1, original.reservation().executionId());
            query.setString(2, original.invocation().invocationId());
            try (var row = query.executeQuery()) {
                if (!row.next() || !Arrays.equals(row.getBytes(1), observation.responseBytes())
                        || !Arrays.equals(row.getBytes(2), observation.responseDigest())
                        || row.getLong(3) != proof.retainedMembers().size()
                        || !proof.retainedMembershipSha256().equals(row.getString(4))) {
                    throw new IllegalStateException("Row observation differs from its original accepted response");
                }
            }
        }
    }

    static void retainTransaction(Connection connection, Issuance issued, String path, ExactReceipt receipt)
            throws SQLException {
        var revision = receipt.revision();
        try (var statement = connection.prepareStatement("""
                UPDATE managed_source_mutation_preparations
                SET transaction_relative_path=?,transaction_provider=?,transaction_scope_sha256=?,
                    transaction_object_key=?,transaction_version_id=?,transaction_size=?,transaction_sha256=?
                WHERE execution_id=? AND invocation_id=? AND response_bytes IS NOT NULL
                """)) {
            int p = 1;
            statement.setString(p++, path);
            statement.setString(p++, revision.provider().name());
            statement.setString(p++, revision.scopeSha256());
            statement.setString(p++, revision.objectKey());
            statement.setString(p++, revision.versionId());
            statement.setLong(p++, revision.sizeBytes());
            statement.setString(p++, receipt.sha256());
            statement.setString(p++, issued.reservation().executionId());
            statement.setString(p, issued.invocation().invocationId());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Schema mutation transaction lacks its original joined evidence");
            }
        }
    }
}
