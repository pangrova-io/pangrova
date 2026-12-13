package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;

import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Original V51 SDK issuance, isolated by the already fenced maintenance publication and role marker. */
final class JdbcLanceFinalizationInvocations {
    private static final int PRODUCER_PAGE = 1;
    private static final int OBSERVER_PAGE = 2;
    private static final String PRODUCER = "_pangrova/maintenance/finalization/producer";
    private static final String OBSERVER = "_pangrova/maintenance/finalization/observer";

    private JdbcLanceFinalizationInvocations() {}

    record Original(SourcePrepareInvocation issuance, Optional<byte[]> joined) {
        Original {
            joined = joined.map(byte[]::clone);
        }

        @Override public Optional<byte[]> joined() { return joined.map(byte[]::clone); }
    }

    /** Caller has locked the original maintenance publication and checked the original run and live owner. */
    static Original issue(Connection connection, SourcePublicationReservation reservation, ExecutionAnchor owner,
            LanceCompactionFinalWorkerLease lease, String endpoint, byte[] digest, Optional<byte[]> producerDigest)
            throws SQLException {
        requireOwner(reservation, owner, lease);
        if (lease.role() == LanceCompactionFinalWorkerLease.Role.OBSERVER) {
            var producer = reopen(connection, reservation, owner, LanceCompactionFinalWorkerLease.Role.PRODUCER)
                    .filter(original -> original.joined().isPresent()).orElseThrow(() ->
                            new IllegalStateException("Lance final observer requires the original joined producer"));
            if (producerDigest.isEmpty() || endpoint.equals(producer.issuance().workerEndpoint())
                    || !MessageDigest.isEqual(producer.issuance().requestSha256(), producerDigest.orElseThrow())) {
                throw new IllegalStateException("Lance final observer requires its original Worker pair");
            }
            verifiedFinalPair(connection, reservation);
        } else if (producerDigest.isPresent()) {
            throw new IllegalArgumentException("A Lance final producer cannot borrow another invocation");
        }
        var existing = reopen(connection, reservation, owner, lease.role());
        if (existing.isPresent()) {
            var original = existing.orElseThrow();
            requireAssigned(original.issuance(), endpoint, digest);
            return original;
        }
        var invocation = JdbcSourcePreparationInvocations.issue(connection, reservation, owner, index(lease.role()),
                path(lease.role()), endpoint, digest);
        return new Original(invocation, Optional.empty());
    }

    /** Reopens a previously issued role without assigning an invocation or acknowledging any existing one. */
    static Original requireIssued(Connection connection, SourcePublicationReservation reservation,
            ExecutionAnchor owner, LanceCompactionFinalWorkerLease lease, String endpoint, byte[] digest,
            SourcePrepareInvocation offered) throws SQLException {
        requireOwner(reservation, owner, lease);
        var found = reopen(connection, reservation, owner, lease.role()).orElseThrow(() ->
                new IllegalStateException("No original Lance finalization invocation to reopen"));
        var saved = found.issuance();
        requireAssigned(saved, endpoint, digest);
        requireAssigned(offered, endpoint, digest);
        if (!saved.executionId().equals(offered.executionId()) || !saved.fingerprint().equals(offered.fingerprint())
                || !saved.invocationId().equals(offered.invocationId()) || saved.pageIndex() != offered.pageIndex()
                || !saved.afterPath().equals(offered.afterPath())) {
            throw new IllegalArgumentException("Lance finalization differs from its original issued invocation");
        }
        if (lease.role() == LanceCompactionFinalWorkerLease.Role.PRODUCER && found.joined().isPresent()) {
            throw new IllegalStateException("The original Lance final producer has already joined");
        }
        return found;
    }

    static Original join(Connection connection, SourcePublicationReservation reservation, ExecutionAnchor owner,
            LanceCompactionFinalWorkerLease lease, String endpoint, byte[] digest,
            LanceCompactionAuthority.FinalIdentity identity, LanceCompactionFinalJoin joined, String registeredWorker,
            WorkerExecutionIdentity live) throws SQLException {
        requireOwner(reservation, owner, lease);
        var found = reopen(connection, reservation, owner, lease.role()).orElseThrow(() ->
                new IllegalStateException("No original Lance finalization invocation to acknowledge"));
        var invocation = found.issuance();
        requireAssigned(invocation, endpoint, digest);
        byte[] response = joined.verifyOriginal(invocation, lease, identity, registeredWorker, live);
        // The existing lane owns publication; this only records genuine drain. Both roles must
        // have verified immutable final objects and neither a new response nor an expiry imputes success.
        requireJoinedMetadata(verifiedFinalPair(connection, reservation), identity, joined.outcome());
        JdbcSourcePreparationInvocations.acknowledge(connection, reservation, invocation, response);
        return new Original(invocation, Optional.of(response));
    }

    /** Never infer a previously joined response from expiry, new registration or matching object bytes. */
    static Optional<Original> reopen(Connection connection, SourcePublicationReservation reservation,
            ExecutionAnchor owner, LanceCompactionFinalWorkerLease.Role role) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT * FROM managed_source_prepare_invocations
                WHERE fingerprint=? AND page_index=? AND after_path=? FOR SHARE
                """)) {
            query.setString(1, reservation.fingerprint());
            query.setInt(2, index(role));
            query.setString(3, path(role));
            try (var row = query.executeQuery()) {
                if (!row.next()) return Optional.empty();
                if (!reservation.executionId().equals(row.getString("execution_id"))
                        || !owner.ownerId().equals(row.getString("issued_owner_id"))
                        || !owner.ownerIncarnation().equals(row.getString("issued_owner_incarnation"))
                        || owner.fencingToken() != row.getLong("issued_owner_token")) {
                    throw new IllegalStateException("Original Lance finalization issuance belongs to another owner");
                }
                var invocation = new SourcePrepareInvocation(reservation.executionId(), reservation.fingerprint(),
                        row.getString("invocation_id"), index(role), path(role), row.getString("worker_endpoint"),
                        row.getBytes("request_sha256"));
                byte[] joined = row.getBytes("response_sha256");
                String state = row.getString("state");
                if (!("ISSUED".equals(state) && joined == null
                        || "DRAINED".equals(state) && joined != null && joined.length == 32) || row.next()) {
                    throw new IllegalStateException("Lance finalization has ambiguous durable invocation evidence");
                }
                return Optional.of(new Original(invocation, Optional.ofNullable(joined)));
            }
        }
    }

    private record Metadata(long bytes, String sha256) {}

    private static Map<String, Metadata> verifiedFinalPair(Connection connection,
            SourcePublicationReservation reservation) throws SQLException {
        try (var sql = connection.prepareStatement("""
                SELECT s.uri,s.bytes,encode(s.sha256,'hex')
                FROM write_commit_reserved_objects s JOIN iceberg_object_owners o USING(fingerprint)
                WHERE o.maintenance_publication_fingerprint=? AND s.storage_scope=? AND s.state='VERIFIED'
                FOR SHARE OF s
                """)) {
            sql.setString(1, reservation.fingerprint());
            sql.setString(2, reservation.exactRevisionScopeSha256());
            var actual = new HashMap<String, Metadata>();
            try (var rows = sql.executeQuery()) {
                while (rows.next()) {
                    if (actual.put(rows.getString(1), new Metadata(rows.getLong(2), rows.getString(3))) != null) {
                        throw new IllegalStateException("Original Lance final metadata contains duplicate slots");
                    }
                }
            }
            var root = reservation.base().datasetUri() + "/";
            if (!actual.keySet().equals(Set.of(root + reservation.manifestRelativePath(),
                    root + LanceCompactionAuthority.transactionRelativePath(reservation)))) {
                throw new IllegalStateException("Lance final observer requires both original verified objects");
            }
            return Map.copyOf(actual);
        }
    }

    private static void requireJoinedMetadata(Map<String, Metadata> original,
            LanceCompactionAuthority.FinalIdentity identity, LanceCompactionFinalJoin.Outcome outcome) {
        var manifest = original.get(identity.manifestUri());
        var transaction = original.get(identity.transactionUri());
        if (outcome instanceof LanceCompactionFinalJoin.Frozen frozen
                && manifest.equals(new Metadata(frozen.manifest().bytes(), frozen.manifest().sha256()))
                && transaction.equals(new Metadata(frozen.transaction().bytes(), frozen.transaction().sha256()))) {
            return;
        }
        if (outcome instanceof LanceCompactionFinalJoin.Observation observation
                && manifest.sha256().equals(observation.observed().manifestSha256())
                && transaction.sha256().equals(observation.observed().transactionSha256())) {
            return;
        }
        throw new IllegalArgumentException("Joined Lance response differs from its original verified metadata");
    }

    static void requireAssigned(SourcePrepareInvocation invocation, String endpoint, byte[] requestSha256) {
        if (!invocation.workerEndpoint().equals(endpoint)
                || !MessageDigest.isEqual(invocation.requestSha256(), requestSha256)) {
            throw new IllegalStateException("Lance finalization differs from its original issued assignment");
        }
    }

    private static void requireOwner(SourcePublicationReservation reservation, ExecutionAnchor owner,
            LanceCompactionFinalWorkerLease lease) {
        var supplied = lease.owner();
        if (!reservation.executionId().equals(owner.executionId())
                || !owner.executionId().equals(supplied.executionId()) || !owner.ownerId().equals(supplied.ownerId())
                || !owner.ownerIncarnation().equals(supplied.ownerIncarnation())
                || owner.fencingToken() != supplied.fencingToken()
                || lease.deadlineEpochMs() > owner.expiresAt().toEpochMilli()) {
            throw new IllegalStateException("Lance finalization has no current original maintenance owner");
        }
    }

    private static int index(LanceCompactionFinalWorkerLease.Role role) {
        return role == LanceCompactionFinalWorkerLease.Role.PRODUCER ? PRODUCER_PAGE : OBSERVER_PAGE;
    }

    private static String path(LanceCompactionFinalWorkerLease.Role role) {
        return role == LanceCompactionFinalWorkerLease.Role.PRODUCER ? PRODUCER : OBSERVER;
    }
}
