package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.security.MessageDigest;
import java.util.List;
import java.util.UUID;
import java.util.Optional;

/** Durable SDK-call issuance and exact join receipts, on the already fenced catalog transaction. */
final class JdbcSourcePreparationInvocations {
    private static final int MAX_ISSUED_INVOCATIONS = 8192;

    private JdbcSourcePreparationInvocations() {}

    static SourcePrepareInvocation issue(Connection connection, SourcePublicationReservation reservation,
        ExecutionAnchor owner, int page, String after, String endpoint, byte[] requestSha256) throws SQLException {
        var invocation = new SourcePrepareInvocation(reservation.executionId(), reservation.fingerprint(),
            UUID.randomUUID().toString().replace("-", ""), page, after, endpoint, requestSha256);
        // The candidate row is locked by the caller, so retries cannot race past this resource bound.
        try (var statement = connection
            .prepareStatement("SELECT count(*) FROM managed_source_prepare_invocations WHERE fingerprint=?")) {
            statement.setString(1, reservation.fingerprint());
            try (var result = statement.executeQuery()) {
                result.next();
                if (result.getLong(1) >= MAX_ISSUED_INVOCATIONS) {
                    throw new IllegalStateException("Preparation invocation budget exhausted");
                }
            }
        }
        try (var statement = connection.prepareStatement("INSERT INTO managed_source_prepare_invocations "
            + "(invocation_id,fingerprint,execution_id,page_index,after_path,worker_endpoint,request_sha256,"
            + "issued_owner_id,issued_owner_incarnation,issued_owner_token,state,issued_at) "
            + "VALUES(?,?,?,?,?,?,?,?,?,?,'ISSUED',clock_timestamp())")) {
            statement.setString(1, invocation.invocationId());
            statement.setString(2, invocation.fingerprint());
            statement.setString(3, invocation.executionId());
            statement.setInt(4, invocation.pageIndex());
            statement.setString(5, invocation.afterPath());
            statement.setString(6, invocation.workerEndpoint());
            statement.setBytes(7, invocation.requestSha256());
            statement.setString(8, owner.ownerId());
            statement.setString(9, owner.ownerIncarnation());
            statement.setLong(10, owner.fencingToken());
            statement.executeUpdate();
        }
        return invocation;
    }

    /** The callback can reopen only its original current owner's issued immutable request. */
    static SourcePrepareInvocation requireIssuedOrdinary(Connection connection,
            SourcePublicationReservation reservation, ExecutionAnchor owner, String invocationId,
            String endpoint, byte[] requestSha256)
            throws SQLException {
        return requireOrdinaryCandidate(connection, reservation, owner, invocationId, endpoint, requestSha256, null);
    }

    /** A repeated actual joined response must retain the very same original digest. */
    static SourcePrepareInvocation requireOrdinaryCandidate(Connection connection,
            SourcePublicationReservation reservation, ExecutionAnchor owner, String invocationId,
            String endpoint, byte[] requestSha256, byte[] joinedCandidateSha256)
            throws SQLException {
        var invocation = new SourcePrepareInvocation(reservation.executionId(), reservation.fingerprint(),
                invocationId, 0, "", endpoint, requestSha256);
        try (var read = connection.prepareStatement("""
                SELECT * FROM managed_source_prepare_invocations WHERE invocation_id=? FOR SHARE
                """)) {
            read.setString(1, invocationId);
            try (var row = read.executeQuery()) {
                if (!row.next() || !ordinaryCandidateState(row, joinedCandidateSha256) || !sameIssuance(invocation, row)
                        || !owner.ownerId().equals(row.getString("issued_owner_id"))
                        || !owner.ownerIncarnation().equals(row.getString("issued_owner_incarnation"))
                        || owner.fencingToken() != row.getLong("issued_owner_token")) {
                    throw new IllegalStateException("Ordinary preparation has no exact current original issuance");
                }
                return invocation;
            }
        }
    }

    record OriginalOrdinary(SourcePrepareInvocation issuance, Optional<byte[]> joined, ByteString observedStage,
            List<String> removedDataPaths) {
        OriginalOrdinary {
            joined = joined.map(byte[]::clone);
            removedDataPaths = List.copyOf(removedDataPaths);
        }
        @Override public Optional<byte[]> joined() { return joined.map(byte[]::clone); }
    }

    /** The original invocation is immutable; a current owner can reopen its already joined facts. */
    static Optional<OriginalOrdinary> originalOrdinary(Connection c, SourcePublicationReservation reservation)
            throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT * FROM managed_source_prepare_invocations WHERE fingerprint=? FOR SHARE
                """)) {
            query.setString(1, reservation.fingerprint());
            try (var row = query.executeQuery()) {
                if (!row.next()) return Optional.empty();
                if (!reservation.executionId().equals(row.getString("execution_id"))
                        || row.getInt("page_index") != 0 || !row.getString("after_path").isEmpty()) {
                    throw new IllegalStateException("Original ordinary invocation differs from its reserved source");
                }
                var issuance = new SourcePrepareInvocation(reservation.executionId(), reservation.fingerprint(),
                        row.getString("invocation_id"), 0, "", row.getString("worker_endpoint"),
                        row.getBytes("request_sha256"));
                String state = row.getString("state");
                byte[] joined = row.getBytes("response_sha256");
                byte[] stage = row.getBytes("frozen_stage_observed_sha256");
                var removed = removedDataPaths(row);
                if (!("ISSUED".equals(state) && joined == null && stage == null && removed.isEmpty()
                        || "DRAINED".equals(state) && joined != null && joined.length == 32
                            && (stage == null || stage.length == 32)) || row.next()) {
                    throw new IllegalStateException("Original ordinary invocation has ambiguous retained facts");
                }
                return Optional.of(new OriginalOrdinary(issuance, Optional.ofNullable(joined),
                        stage == null ? ByteString.EMPTY : ByteString.copyFrom(stage), removed));
            }
        }
    }

    private static List<String> removedDataPaths(ResultSet row) throws SQLException {
        var paths = row.getArray("removed_data_paths");
        try {
            return List.of((String[]) paths.getArray());
        } finally {
            paths.free();
        }
    }

    private static boolean ordinaryCandidateState(ResultSet row, byte[] candidate) throws SQLException {
        return "ISSUED".equals(row.getString("state"))
                || (candidate != null && "DRAINED".equals(row.getString("state"))
                    && MessageDigest.isEqual(candidate, row.getBytes("response_sha256")));
    }

    static void acknowledge(Connection connection, SourcePublicationReservation reservation,
        SourcePrepareInvocation invocation, byte[] responseSha256) throws SQLException {
        acknowledge(connection, reservation, invocation, responseSha256, ByteString.EMPTY, List.of());
    }

    static void acknowledge(Connection connection, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] responseSha256, ByteString observedStage,
            List<String> removedDataPaths) throws SQLException {
        if (!reservation.executionId().equals(invocation.executionId())
                || !reservation.fingerprint().equals(invocation.fingerprint())
                || responseSha256 == null || responseSha256.length != 32
                || (!observedStage.isEmpty() && observedStage.size() != 32)) {
            throw new IllegalArgumentException("SDK join receipt differs from its source invocation");
        }
        try (var statement = connection.prepareStatement("SELECT * FROM managed_source_prepare_invocations "
            + "WHERE invocation_id=? FOR UPDATE")) {
            statement.setString(1, invocation.invocationId());
            try (var result = statement.executeQuery()) {
                if (!result.next() || !sameIssuance(invocation, result)) {
                    throw new IllegalArgumentException("SDK join receipt has no exact durable issuance");
                }
                if (result.getString("state").equals("DRAINED")) {
                    byte[] retained = result.getBytes("frozen_stage_observed_sha256");
                    if (!removedDataPaths.equals(removedDataPaths(result))
                            || !MessageDigest.isEqual(responseSha256, result.getBytes("response_sha256"))
                            || !MessageDigest.isEqual(observedStage.toByteArray(),
                                    retained == null ? new byte[0] : retained)) {
                        throw new IllegalArgumentException("SDK join replay conflicts with its exact response");
                    }
                    return;
                }
            }
        }
        try (var statement = connection.prepareStatement("UPDATE managed_source_prepare_invocations "
            + "SET state='DRAINED',response_sha256=?,drained_at=clock_timestamp(),"
            + "frozen_stage_observed_sha256=?,removed_data_paths=? WHERE invocation_id=? AND state='ISSUED'")) {
            statement.setBytes(1, responseSha256);
            statement.setBytes(2, observedStage.isEmpty() ? null : observedStage.toByteArray());
            var paths = connection.createArrayOf("text", removedDataPaths.toArray(String[]::new));
            try {
                statement.setArray(3, paths);
                statement.setString(4, invocation.invocationId());
                if (statement.executeUpdate() != 1) {
                    throw new IllegalStateException("SDK join receipt lost its issuance");
                }
            } finally {
                paths.free();
            }
        }
    }

    /** Binds the current page to the same durable invocation and original joined response digest. */
    static void requireJoinedPage(Connection connection, SourcePublicationReservation reservation,
            org.pangrova.connector.api.metadata.SourceObjectPage page, SourcePrepareInvocation invocation,
            byte[] responseSha256) throws SQLException {
        if (!reservation.fingerprint().equals(invocation.fingerprint())
                || !reservation.executionId().equals(invocation.executionId())
                || page.index() != invocation.pageIndex() || !page.afterPath().equals(invocation.afterPath())
                || responseSha256 == null || responseSha256.length != 32) {
            throw new IllegalArgumentException("Source page differs from its joined SDK invocation");
        }
        requireJoinedResponse(connection, invocation, responseSha256);
    }

    /** One original response contract shared by legacy page registration and private complete closure admission. */
    static void requireJoinedResponse(Connection connection, SourcePrepareInvocation invocation, byte[] responseSha256)
            throws SQLException {
        if (responseSha256 == null || responseSha256.length != 32) {
            throw new IllegalArgumentException("Joined response requires exact SHA-256");
        }
        try (var query = connection.prepareStatement("SELECT * FROM managed_source_prepare_invocations "
                + "WHERE invocation_id=? FOR SHARE")) {
            query.setString(1, invocation.invocationId());
            try (var row = query.executeQuery()) {
                if (!row.next() || !"DRAINED".equals(row.getString("state")) || !sameIssuance(invocation, row)
                        || !MessageDigest.isEqual(responseSha256, row.getBytes("response_sha256"))) {
                    throw new IllegalStateException("Source has no original joined producer acknowledgment");
                }
            }
        }
    }

    /** Only the retained original unjoined invocation may receive the authenticated command proof. */
    static void requirePendingIndex(Connection connection, SourcePrepareInvocation invocation, ExecutionAnchor owner)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT * FROM managed_source_prepare_invocations WHERE invocation_id=? FOR SHARE
                """)) {
            query.setString(1, invocation.invocationId());
            try (var row = query.executeQuery()) {
                if (!row.next() || !"ISSUED".equals(row.getString("state")) || !sameIssuance(invocation, row)
                        || row.getBytes("response_sha256") != null
                        || !owner.ownerId().equals(row.getString("issued_owner_id"))
                        || !owner.ownerIncarnation().equals(row.getString("issued_owner_incarnation"))
                        || owner.fencingToken() != row.getLong("issued_owner_token")) {
                    throw new IllegalStateException("Scalar index command lacks its original pending SDK invocation");
                }
            }
        }
    }

    private static boolean sameIssuance(SourcePrepareInvocation invocation, ResultSet row) throws SQLException {
        return invocation.fingerprint().equals(row.getString("fingerprint"))
                && invocation.executionId().equals(row.getString("execution_id"))
                && invocation.pageIndex() == row.getInt("page_index")
                && invocation.afterPath().equals(row.getString("after_path"))
                && invocation.workerEndpoint().equals(row.getString("worker_endpoint"))
                && MessageDigest.isEqual(invocation.requestSha256(), row.getBytes("request_sha256"));
    }

    static void requireJoinedPage(Connection connection, SourcePublicationReservation reservation,
        org.pangrova.connector.api.metadata.SourceObjectPage page) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT 1 FROM managed_source_prepare_invocations "
            + "WHERE fingerprint=? AND execution_id=? AND page_index=? AND after_path=? AND "
            + "state='DRAINED' LIMIT 1")) {
            statement.setString(1, reservation.fingerprint());
            statement.setString(2, reservation.executionId());
            statement.setInt(3, page.index());
            statement.setString(4, page.afterPath());
            try (var result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new IllegalStateException("Source object page has no actual joined SDK invocation receipt");
                }
            }
        }
    }
}
