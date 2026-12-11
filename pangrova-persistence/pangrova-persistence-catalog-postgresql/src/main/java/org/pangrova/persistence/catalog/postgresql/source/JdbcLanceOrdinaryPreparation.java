package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.catalog.LanceOrdinaryPreparationRequest;

import java.net.URI;
import java.net.URISyntaxException;
import java.sql.Connection;
import java.sql.SQLException;

/** Existing original request/registration identity. No new endpoint or authority is inferred from the wire. */
final class JdbcLanceOrdinaryPreparation {
    private JdbcLanceOrdinaryPreparation() {}

    static void requireOriginal(LanceOrdinaryPreparationRequest request, SourcePublicationReservation reservation,
            WriteCommitEntry intent, ExecutionAnchor owner) {
        request.requireOriginal(reservation, new LanceOrdinaryPreparationRequest.Intent(intent.queryId(),
                intent.commitFingerprint(), intent.tenantId(), intent.principal(), intent.writeOutputBinding(),
                intent.state() == WriteCommitState.PENDING && intent.publication() == null, intent.ownerId(),
                intent.ownerIncarnation(), intent.executionFencingToken(), intent.fragments()), owner);
    }

    static void requireFirstInvocation(Connection c, SourcePublicationReservation reservation) throws SQLException {
        try (var read = c.prepareStatement("SELECT 1 FROM managed_source_prepare_invocations WHERE fingerprint=?")) {
            read.setString(1, reservation.fingerprint());
            try (var row = read.executeQuery()) {
                if (row.next()) {
                    throw new IllegalStateException("Original ordinary preparation remains retained; no redispatch");
                }
            }
        }
    }

    static void requirePublicationOwner(Connection c, SourcePublicationReservation reservation) throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT require_current_ordinary_final_owner(ordinary_publication_fingerprint)
                FROM iceberg_object_owners WHERE fingerprint=? AND ordinary_publication_fingerprint=?
                FOR SHARE
                """)) {
            read.setString(1, reservation.fingerprint());
            read.setString(2, reservation.fingerprint());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original final publication owner is absent");
            }
        }
    }

    static SourceTableKey publicationKey(Connection c, LanceOrdinaryPreparationRequest request) throws SQLException {
        if (!Sha256Digests.isSha256Hex(request.fingerprint())
                || !request.invocationId().matches("[0-9a-f]{32}")) {
            throw new IllegalArgumentException("Ordinary preparation lacks its original immutable invocation");
        }
        try (var read = c.prepareStatement("""
                SELECT tenant_id,schema_name,table_name FROM managed_source_publications
                WHERE fingerprint=? AND execution_id=? AND state IN ('PREPARING','PREPARED') FOR SHARE
                """)) {
            read.setString(1, request.fingerprint());
            read.setString(2, request.executionId());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original ordinary publication is not retained");
                return new SourceTableKey(row.getString("tenant_id"),
                        new SchemaTableName(row.getString("schema_name"), row.getString("table_name")));
            }
        }
    }

    /** Look up the actual original registered process; no current host/port alias can assume its incarnation. */
    static String registeredEndpoint(Connection c, LanceOrdinaryPreparationRequest original) throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT host,http_port FROM worker_registry WHERE worker_id=? AND admission_domain_id=?
                    AND incarnation_id=? FOR SHARE
                """)) {
            read.setString(1, original.workerId());
            read.setString(2, original.workerDomain());
            read.setString(3, original.workerIncarnation());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original preparation Worker registration is absent");
                String host = row.getString("host");
                int port = row.getInt("http_port");
                try {
                    return new URI("http", null, host, port, "/v1/native-dataset/control", null, null).toString();
                } catch (URISyntaxException invalid) {
                    throw new IllegalStateException("Original registered Worker endpoint is malformed", invalid);
                }
            }
        }
    }

}
