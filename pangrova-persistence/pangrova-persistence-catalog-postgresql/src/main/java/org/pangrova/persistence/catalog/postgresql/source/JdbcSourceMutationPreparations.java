package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.catalog.LanceScalarIndexAuthority;
import org.pangrova.protocol.catalog.LanceOfficialIndexAuthority;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence;
import org.pangrova.protocol.catalog.LanceOfficialIndexEvidence;
import org.pangrova.protocol.catalog.LanceScalarIndexProposal;
import org.pangrova.protocol.catalog.LanceOfficialIndexProposal;
import org.pangrova.connector.api.metadata.SourceRowDeletionIntent;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceRealtimeEventInitializationIntent;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Issuance;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Request;
import org.pangrova.protocol.catalog.SourceMutationEvidence.Response;
import org.pangrova.protocol.catalog.RealtimeEventInitializationEvidence;
import org.pangrova.protocol.catalog.SourceRealtimeEventInitializationAuthority;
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
        insert(connection, reservation, invocation, request.principal(), scope, request.bytes(),
                request.transactionUuid(), request.timestampEpochNanos(), request.fieldAllocationId());
    }

    static void insertIndex(Connection connection, LanceScalarIndexEvidence.Request request,
            SourcePrepareInvocation invocation, byte[] scope) throws SQLException {
        insert(connection, request.reservation(), invocation, request.proposal().principal(), scope, request.bytes(),
                request.proposal().transactionId().toString(), request.timestampNanos(), Optional.empty());
    }

    static void insertIndex(Connection connection, LanceOfficialIndexEvidence.Request request,
            SourcePrepareInvocation invocation, byte[] scope) throws SQLException {
        insert(connection, request.reservation(), invocation, request.proposal().principal(), scope, request.bytes(),
                request.proposal().transactionId().toString(), request.timestampNanos(), Optional.empty());
    }

    private static void insert(Connection connection, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, String principal, byte[] scope, byte[] request,
            String transactionUuid, long timestamp, Optional<String> fieldAllocationId) throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO managed_source_mutation_preparations(
                    execution_id,fingerprint,invocation_id,principal,authorization_scope,request_bytes,request_sha256,
                    transaction_uuid,timestamp_epoch_nanos,field_allocation_id)
                VALUES(?,?,?,?,?,?,?,?::uuid,?,?)
                """)) {
            statement.setString(1, reservation.executionId());
            statement.setString(2, reservation.fingerprint());
            statement.setString(3, invocation.invocationId());
            statement.setString(4, principal);
            statement.setBytes(5, scope);
            statement.setBytes(6, request);
            statement.setBytes(7, invocation.requestSha256());
            statement.setString(8, transactionUuid);
            statement.setLong(9, timestamp);
            statement.setString(10, fieldAllocationId.orElse(null));
            statement.executeUpdate();
        }
    }

    static Optional<Stored> read(Connection connection, SourcePublicationReservation reservation,
            SourceSchemaEvolutionIntent intent) throws SQLException {
        var wire = readWire(connection, reservation);
        if (wire.isEmpty()) return Optional.empty();
        var original = wire.orElseThrow();
        if (!java.util.Set.of("RENAME_COLUMN", "DROP_COLUMN", "ADD_NULL_COLUMN", "CHANGE_COLUMN_TYPE")
                .contains(original.operation())) {
            throw new IllegalArgumentException("Expected schema mutation");
        }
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
        if (!original.principal().equals(request.principal())) {
            throw new SecurityException("Original row mutation principal changed");
        }
        request.requireOriginalClosure(JdbcSourceExactClosures.accepted(connection, intent.base().reference())
                .orElseThrow(() -> new IllegalStateException("Original row deletion lost its accepted closure")));
        var issued = new Issuance(reservation, original.invocation(), request, joined(original, request), false);
        return Optional.of(new RowDeletionStored(issued, original.principal(), original.authorizationScope()));
    }

    record IndexStored(LanceScalarIndexAuthority.Issued issued, byte[] authorizationScope) {
        IndexStored {
            authorizationScope = authorizationScope.clone();
        }

        @Override public byte[] authorizationScope() { return authorizationScope.clone(); }
    }

    record OfficialIndexStored(LanceOfficialIndexAuthority.Issued issued, byte[] authorizationScope) {
        OfficialIndexStored {
            authorizationScope = authorizationScope.clone();
        }

        @Override public byte[] authorizationScope() { return authorizationScope.clone(); }
    }

    static Optional<IndexStored> readIndex(Connection connection, LanceScalarIndexProposal proposal)
            throws SQLException {
        var wire = readWire(connection, proposal.reservation());
        if (wire.isEmpty()) return Optional.empty();
        var original = wire.orElseThrow();
        if (!"CREATE_SCALAR_INDEX".equals(original.operation())
                || !proposal.principal().equals(original.principal())) {
            throw new IllegalArgumentException("Expected original scalar index mutation");
        }
        var request = LanceScalarIndexEvidence.reopenRequest(proposal, original.request());
        var joined = Optional.ofNullable(original.response())
                .map(bytes -> LanceScalarIndexEvidence.reopenPrepared(request, bytes));
        if (joined.isPresent()) {
            JdbcSourcePreparationInvocations.requireJoinedResponse(connection, original.invocation(),
                    joined.orElseThrow().digest());
        }
        return Optional.of(new IndexStored(new LanceScalarIndexAuthority.Issued(
                request, original.invocation(), joined, false), original.authorizationScope()));
    }

    static Optional<OfficialIndexStored> readIndex(Connection connection, LanceOfficialIndexProposal proposal)
            throws SQLException {
        var wire = readWire(connection, proposal.reservation());
        if (wire.isEmpty()) return Optional.empty();
        var original = wire.orElseThrow();
        if (!"CREATE_OFFICIAL_INDEX".equals(original.operation())
                || !proposal.principal().equals(original.principal())) {
            throw new IllegalArgumentException("Expected original official index mutation");
        }
        var request = LanceOfficialIndexEvidence.reopenRequest(proposal, original.request());
        var joined = Optional.ofNullable(original.response())
                .map(bytes -> LanceOfficialIndexEvidence.reopenPrepared(request, bytes));
        if (joined.isPresent()) {
            JdbcSourcePreparationInvocations.requireJoinedResponse(connection, original.invocation(),
                    joined.orElseThrow().digest());
        }
        return Optional.of(new OfficialIndexStored(new LanceOfficialIndexAuthority.Issued(
                request, original.invocation(), joined, false), original.authorizationScope()));
    }

    static Optional<Stored> readEvent(Connection connection, SourcePublicationReservation reservation,
            SourceRealtimeEventInitializationIntent intent) throws SQLException {
        var wire = readWire(connection, reservation);
        if (wire.isEmpty()) return Optional.empty();
        var original = wire.orElseThrow();
        if (!"INITIALIZE_REALTIME_EVENT".equals(original.operation())) {
            throw new IllegalArgumentException("Expected original realtime initialization");
        }
        var request = Request.reopenEvent(intent, original.request());
        var issued = new Issuance(reservation, original.invocation(), request, joined(original, request), false);
        if (issued.joined().isPresent()) {
            JdbcSourcePreparationInvocations.requireJoinedResponse(connection, original.invocation(),
                    issued.joined().orElseThrow().digest());
        }
        return Optional.of(new Stored(issued, original.principal(), original.authorizationScope()));
    }

    private static Optional<Response> joined(Wire wire, Request request) {
        return Optional.ofNullable(wire.response()).map(request::reopenResponse);
    }

    private static Optional<Wire> readWire(Connection connection, SourcePublicationReservation reservation)
            throws SQLException {
        return readWire(connection, reservation.executionId(), reservation.fingerprint());
    }

    private static Optional<Wire> readWire(Connection connection, String executionId, String fingerprint)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT m.*, i.worker_endpoint, intent.operation
                FROM managed_source_mutation_preparations m
                JOIN managed_source_prepare_invocations i USING(invocation_id)
                JOIN managed_source_mutation_intents intent ON intent.execution_id=m.execution_id
                WHERE m.execution_id=? FOR UPDATE OF m
                """)) {
            statement.setString(1, executionId);
            try (var row = statement.executeQuery()) {
                if (!row.next()) return Optional.empty();
                if (!fingerprint.equals(row.getString("fingerprint"))) {
                    throw new IllegalArgumentException("Mutation candidate differs from original issuance");
                }
                var invocation = new SourcePrepareInvocation(executionId, fingerprint,
                        row.getString("invocation_id"), 0, "", row.getString("worker_endpoint"),
                        row.getBytes("request_sha256"));
                return Optional.of(new Wire(invocation, row.getString("principal"), row.getBytes("authorization_scope"),
                        row.getBytes("request_bytes"), row.getBytes("response_bytes"), row.getString("operation")));
            }
        }
    }

    static Optional<LanceScalarIndexProposal> reopenIndexLayout(Connection connection,
            LanceScalarIndexProposal base) throws SQLException {
        var issued = fingerprint(connection, base.executionId());
        if (issued.isEmpty()) return Optional.empty();
        String fingerprint = issued.orElseThrow();
        var original = readWire(connection, base.executionId(), fingerprint).orElseThrow();
        if (!"CREATE_SCALAR_INDEX".equals(original.operation()) || !base.principal().equals(original.principal())) {
            throw new IllegalArgumentException("Expected original scalar index mutation");
        }
        if (!Arrays.equals(original.invocation().requestSha256(),
                org.pangrova.common.crypto.Sha256Digests.sha256().digest(original.request()))) {
            throw new IllegalStateException("Original scalar index issuance bytes fail their durable digest");
        }
        return Optional.of(LanceScalarIndexEvidence.reopenProposal(base, fingerprint, original.request()));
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
        join(connection, original.reservation(), original.invocation(), result.bytes(), result.digest(), null);
    }

    static void joinIndex(Connection connection, LanceScalarIndexAuthority.Issued original,
            LanceScalarIndexEvidence.Prepared actual) throws SQLException {
        String members = actual.candidate().sdkRoster().map(joined -> {
            var projection = CanonicalJsonMapper.createObjectNode();
            for (var member : joined.indexMembers()) {
                projection.putObject(member.relativePath())
                        .put("bytes", member.bytes()).put("sha256", member.sha256());
            }
            return CanonicalJsonMapper.writeValueAsStringUnchecked(projection);
        }).orElse(null);
        join(connection, original.request().reservation(), original.invocation(), actual.bytes(), actual.digest(),
                members);
    }

    static void joinIndex(Connection connection, LanceOfficialIndexAuthority.Issued original,
            LanceOfficialIndexEvidence.Prepared actual) throws SQLException {
        join(connection, original.request().reservation(), original.invocation(),
                actual.bytes(), actual.digest(), null);
    }

    private static void join(Connection connection, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] response, byte[] digest, String members) throws SQLException {
        JdbcSourcePreparationInvocations.acknowledge(connection, reservation, invocation, digest);
        try (var statement = connection.prepareStatement("""
                UPDATE managed_source_mutation_preparations
                SET response_bytes=?,response_sha256=?,sdk_index_members=CAST(? AS jsonb)
                WHERE execution_id=? AND invocation_id=? AND (response_bytes IS NULL OR response_bytes=?)
                """)) {
            statement.setBytes(1, response);
            statement.setBytes(2, digest);
            statement.setString(3, members);
            statement.setString(4, reservation.executionId());
            statement.setString(5, invocation.invocationId());
            statement.setBytes(6, response);
            if (statement.executeUpdate() != 1) {
                throw new IllegalArgumentException("Mutation response differs from its original joined SDK result");
            }
        }
    }

    static boolean hasIndexObservation(Connection connection, LanceScalarIndexAuthority.Issued issued)
            throws SQLException {
        return hasIndexObservation(connection, issued.request().reservation(), issued.invocation());
    }

    static boolean hasIndexObservation(Connection connection, LanceOfficialIndexAuthority.Issued issued)
            throws SQLException {
        return hasIndexObservation(connection, issued.request().reservation(), issued.invocation());
    }

    private static boolean hasIndexObservation(Connection connection, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT index_observation_invocation_id FROM managed_source_mutation_preparations
                WHERE fingerprint=? AND invocation_id=?
                """)) {
            query.setString(1, reservation.fingerprint());
            query.setString(2, invocation.invocationId());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original index preparation is absent");
                return row.getString(1) != null;
            }
        }
    }

    private record ObservationWire(SourcePrepareInvocation invocation, byte[] request, byte[] response) {
        ObservationWire {
            request = request.clone();
            response = response == null ? null : response.clone();
        }

        @Override public byte[] request() { return request.clone(); }
        @Override public byte[] response() { return response == null ? null : response.clone(); }
    }

    static Optional<LanceScalarIndexAuthority.ObservationIssued> readIndexObservation(Connection connection,
            LanceScalarIndexAuthority.Issued issued, LanceScalarIndexEvidence.Verified verified) throws SQLException {
        var wire = readIndexObservation(connection, issued.request().reservation(), issued.invocation());
        if (wire.isEmpty()) return Optional.empty();
        var original = wire.orElseThrow();
        var request = LanceScalarIndexEvidence.reopenObserve(issued.joined().orElseThrow(), verified,
                original.request());
        var response = Optional.ofNullable(original.response())
                .map(bytes -> LanceScalarIndexEvidence.reopenObserved(request, bytes));
        if (response.isPresent()) {
            JdbcSourcePreparationInvocations.requireJoinedResponse(connection, original.invocation(),
                    response.orElseThrow().digest());
        }
        return Optional.of(new LanceScalarIndexAuthority.ObservationIssued(request, original.invocation(), response,
                false));
    }

    static Optional<LanceOfficialIndexAuthority.ObservationIssued> readIndexObservation(Connection connection,
            LanceOfficialIndexAuthority.Issued issued, LanceOfficialIndexEvidence.Verified verified)
            throws SQLException {
        var wire = readIndexObservation(connection, issued.request().reservation(), issued.invocation());
        if (wire.isEmpty()) return Optional.empty();
        var original = wire.orElseThrow();
        var request = LanceOfficialIndexEvidence.reopenObserve(issued.joined().orElseThrow(), verified,
                original.request());
        var response = Optional.ofNullable(original.response())
                .map(bytes -> LanceOfficialIndexEvidence.reopenObserved(request, bytes));
        if (response.isPresent()) {
            JdbcSourcePreparationInvocations.requireJoinedResponse(connection, original.invocation(),
                    response.orElseThrow().digest());
        }
        return Optional.of(new LanceOfficialIndexAuthority.ObservationIssued(request, original.invocation(), response,
                false));
    }

    static Optional<SourceRealtimeEventInitializationAuthority.ObservationIssued> readEventObservation(
            Connection connection, Issuance issued, RealtimeEventInitializationEvidence.Verified outputs)
            throws SQLException {
        var wire = readIndexObservation(connection, issued.reservation(), issued.invocation());
        if (wire.isEmpty()) return Optional.empty();
        var original = wire.orElseThrow();
        var request = RealtimeEventInitializationEvidence.reopenObservation(issued, outputs, original.request());
        var response = Optional.ofNullable(original.response())
                .map(bytes -> RealtimeEventInitializationEvidence.reopenObserved(request, bytes));
        if (response.isPresent()) {
            JdbcSourcePreparationInvocations.requireJoinedResponse(connection, original.invocation(),
                    response.orElseThrow().digest());
        }
        return Optional.of(new SourceRealtimeEventInitializationAuthority.ObservationIssued(request,
                original.invocation(), response, false));
    }

    static void issueEventObservation(Connection connection, Issuance issued,
            SourceRealtimeEventInitializationAuthority.ObservationIssued observation) throws SQLException {
        issueIndexObservation(connection, issued.reservation(), issued.invocation(), observation.invocation(),
                observation.request().bytes());
    }

    static void joinEventObservation(Connection connection, Issuance issued,
            SourceRealtimeEventInitializationAuthority.ObservationIssued observation,
            RealtimeEventInitializationEvidence.Observed actual) throws SQLException {
        joinIndexObservation(connection, issued.reservation(), issued.invocation(), observation.invocation(),
                actual.bytes(), actual.digest());
    }

    private static Optional<ObservationWire> readIndexObservation(Connection connection,
            SourcePublicationReservation reservation, SourcePrepareInvocation issued) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT m.index_observation_invocation_id, m.index_observation_request,
                    m.index_observation_response,i.worker_endpoint,i.request_sha256
                FROM managed_source_mutation_preparations m
                JOIN managed_source_prepare_invocations i ON i.invocation_id=m.index_observation_invocation_id
                WHERE m.execution_id=? AND m.fingerprint=? AND m.invocation_id=? FOR UPDATE OF m
                """)) {
            query.setString(1, reservation.executionId());
            query.setString(2, reservation.fingerprint());
            query.setString(3, issued.invocationId());
            try (var row = query.executeQuery()) {
                if (!row.next()) return Optional.empty();
                var invocation = new SourcePrepareInvocation(reservation.executionId(), reservation.fingerprint(),
                        row.getString("index_observation_invocation_id"), 1, reservation.manifestRelativePath(),
                        row.getString("worker_endpoint"), row.getBytes("request_sha256"));
                return Optional.of(new ObservationWire(invocation, row.getBytes("index_observation_request"),
                        row.getBytes("index_observation_response")));
            }
        }
    }

    static void issueIndexObservation(Connection connection, LanceScalarIndexAuthority.Issued issued,
            LanceScalarIndexAuthority.ObservationIssued observation) throws SQLException {
        issueIndexObservation(connection, issued.request().reservation(), issued.invocation(), observation.invocation(),
                observation.request().bytes());
    }

    static void issueIndexObservation(Connection connection, LanceOfficialIndexAuthority.Issued issued,
            LanceOfficialIndexAuthority.ObservationIssued observation) throws SQLException {
        issueIndexObservation(connection, issued.request().reservation(), issued.invocation(), observation.invocation(),
                observation.request().bytes());
    }

    private static void issueIndexObservation(Connection connection, SourcePublicationReservation reservation,
            SourcePrepareInvocation issued, SourcePrepareInvocation observation, byte[] request) throws SQLException {
        try (var update = connection.prepareStatement("""
                UPDATE managed_source_mutation_preparations
                SET index_observation_invocation_id=?,index_observation_request=?
                WHERE execution_id=? AND fingerprint=? AND invocation_id=? AND index_observation_invocation_id IS NULL
                """)) {
            update.setString(1, observation.invocationId());
            update.setBytes(2, request);
            update.setString(3, reservation.executionId());
            update.setString(4, reservation.fingerprint());
            update.setString(5, issued.invocationId());
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Original index observation was not issued");
            }
        }
    }

    static void joinIndexObservation(Connection connection, LanceScalarIndexAuthority.Issued issued,
            LanceScalarIndexAuthority.ObservationIssued observation, LanceScalarIndexEvidence.Observed actual)
            throws SQLException {
        joinIndexObservation(connection, issued.request().reservation(), issued.invocation(), observation.invocation(),
                actual.bytes(), actual.digest());
    }

    static void joinIndexObservation(Connection connection, LanceOfficialIndexAuthority.Issued issued,
            LanceOfficialIndexAuthority.ObservationIssued observation, LanceOfficialIndexEvidence.Observed actual)
            throws SQLException {
        joinIndexObservation(connection, issued.request().reservation(), issued.invocation(), observation.invocation(),
                actual.bytes(), actual.digest());
    }

    private static void joinIndexObservation(Connection connection, SourcePublicationReservation reservation,
            SourcePrepareInvocation issued, SourcePrepareInvocation observation, byte[] response, byte[] digest)
            throws SQLException {
        JdbcSourcePreparationInvocations.acknowledge(connection, reservation, observation,
                digest);
        try (var update = connection.prepareStatement("""
                UPDATE managed_source_mutation_preparations SET index_observation_response=?
                WHERE execution_id=? AND fingerprint=? AND invocation_id=? AND index_observation_invocation_id=?
                    AND index_observation_response IS NULL
                """)) {
            update.setBytes(1, response);
            update.setString(2, reservation.executionId());
            update.setString(3, reservation.fingerprint());
            update.setString(4, issued.invocationId());
            update.setString(5, observation.invocationId());
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Original index observation was not joined");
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
        retainTransaction(connection, issued.reservation(), issued.invocation(), path, receipt);
    }

    static void retainIndexTransaction(Connection connection, LanceScalarIndexAuthority.Issued issued,
            ExactReceipt receipt) throws SQLException {
        retainTransaction(connection, issued.request().reservation(), issued.invocation(),
                issued.request().proposal().transactionRelativePath(), receipt);
    }

    static void retainIndexTransaction(Connection connection, LanceOfficialIndexAuthority.Issued issued,
            ExactReceipt receipt) throws SQLException {
        retainTransaction(connection, issued.request().reservation(), issued.invocation(),
                issued.request().proposal().transactionRelativePath(), receipt);
    }

    private static void retainTransaction(Connection connection, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, String path, ExactReceipt receipt) throws SQLException {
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
            statement.setString(p++, reservation.executionId());
            statement.setString(p, invocation.invocationId());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Schema mutation transaction lacks its original joined evidence");
            }
        }
    }
}
