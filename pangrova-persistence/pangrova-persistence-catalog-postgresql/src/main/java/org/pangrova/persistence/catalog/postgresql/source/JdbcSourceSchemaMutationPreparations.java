package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.SourceSchemaMutationAuthority.Issued;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionRequest;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionResult;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

/** Original bounded mutation request and response bytes on the existing source-authority transaction. */
final class JdbcSourceSchemaMutationPreparations {
    private JdbcSourceSchemaMutationPreparations() { }

    record Stored(Issued issued, String principal, byte[] authorizationScope) {
        Stored {
            authorizationScope = authorizationScope.clone();
        }
        @Override public byte[] authorizationScope() { return authorizationScope.clone(); }
    }

    static void insert(Connection connection, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, PrepareSchemaEvolutionRequest request, byte[] scope)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO managed_source_schema_mutation_preparations(
                    execution_id,fingerprint,invocation_id,principal,authorization_scope,request_bytes,request_sha256,
                    transaction_uuid,timestamp_epoch_nanos)
                VALUES(?,?,?,?,?,?,?,?::uuid,?)
                """)) {
            var identity = request.getSource().getIntent();
            statement.setString(1, reservation.executionId());
            statement.setString(2, reservation.fingerprint());
            statement.setString(3, invocation.invocationId());
            statement.setString(4, request.getSecurity().getPrincipal());
            statement.setBytes(5, scope);
            statement.setBytes(6, request.toByteArray());
            statement.setBytes(7, invocation.requestSha256());
            statement.setString(8, identity.getTransactionUuid());
            statement.setLong(9, identity.getTimestampEpochNanos());
            statement.executeUpdate();
        }
    }

    static Optional<Stored> read(Connection connection, SourcePublicationReservation reservation) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT m.*, i.worker_endpoint
                FROM managed_source_schema_mutation_preparations m
                JOIN managed_source_prepare_invocations i USING(invocation_id)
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
                var request = PrepareSchemaEvolutionRequest.parseFrom(row.getBytes("request_bytes"));
                byte[] result = row.getBytes("response_bytes");
                var joined = result == null ? Optional.<PrepareSchemaEvolutionResult>empty()
                        : Optional.of(PrepareSchemaEvolutionResult.parseFrom(result));
                return Optional.of(new Stored(new Issued(reservation, invocation, request, joined),
                        row.getString("principal"), row.getBytes("authorization_scope")));
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Stored original mutation bytes are malformed", malformed);
            }
        }
    }

    static Optional<String> fingerprint(Connection connection, String executionId) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT fingerprint FROM managed_source_schema_mutation_preparations WHERE execution_id=?
                """)) {
            statement.setString(1, executionId);
            try (var row = statement.executeQuery()) {
                return row.next() ? Optional.of(row.getString(1)) : Optional.empty();
            }
        }
    }

    static void join(Connection connection, Issued original, PrepareSchemaEvolutionResult result) throws SQLException {
        byte[] response = result.toByteArray();
        byte[] digest = ProtocolChecksums.sha256(response).getDigest().toByteArray();
        JdbcSourcePreparationInvocations.acknowledge(connection, original.reservation(), original.invocation(), digest);
        try (var statement = connection.prepareStatement("""
                UPDATE managed_source_schema_mutation_preparations SET response_bytes=?,response_sha256=?
                WHERE execution_id=? AND invocation_id=? AND (response_bytes IS NULL OR response_bytes=?)
                """)) {
            statement.setBytes(1, response);
            statement.setBytes(2, digest);
            statement.setString(3, original.reservation().executionId());
            statement.setString(4, original.invocation().invocationId());
            statement.setBytes(5, response);
            if (statement.executeUpdate() != 1) {
                throw new IllegalArgumentException("Mutation response differs from its original joined SDK result");
            }
        }
    }

    static void retainTransaction(Connection connection, Issued issued, String path, ExactReceipt receipt)
            throws SQLException {
        var revision = receipt.revision();
        try (var statement = connection.prepareStatement("""
                UPDATE managed_source_schema_mutation_preparations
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
