package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;

import java.net.URI;
import java.net.URISyntaxException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.HexFormat;

/** Existing original request/registration identity. No new endpoint or authority is inferred from the wire. */
final class JdbcLanceOrdinaryPreparation {
    private JdbcLanceOrdinaryPreparation() {}

    static void requireOriginal(PrepareDistributedWriteRequest request, SourcePublicationReservation reservation,
            WriteCommitEntry intent, ExecutionAnchor owner) {
        var base = reservation.base();
        var selected = request.getReservation();
        var output = request.getOutputBinding();
        if (request.getSerializedSize() > OrdinaryPublicationWire.MAX_REQUEST_BYTES
                || !request.getUnknownFields().asMap().isEmpty() || !request.hasOrdinaryTargetWorker()
                || request.getOrdinaryTargetWorkerId().isBlank() || !request.hasReservation() || !output.hasLance()
                || !request.getExecutionId().equals(intent.queryId())
                || !request.getCommitFingerprint().equals(intent.commitFingerprint())
                || !intent.tenantId().equals(request.getSecurity().getTenantId())
                || !intent.principal().equals(request.getSecurity().getPrincipal())
                || !Arrays.equals(intent.writeOutputBinding(), output.toByteArray())
                || intent.state() != WriteCommitState.PENDING || intent.publication() != null
                || request.getObjectPageIndex() != 0 || !request.getAfterObjectPath().isEmpty()
                || request.getControlEpoch() <= 0 || request.getDeadlineEpochMs() <= System.currentTimeMillis()
                || request.getDeadlineEpochMs() > owner.expiresAt().toEpochMilli()
                || !ownerIdentity(owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken())
                        .equals(request.getExecutionOwner())
                || !ownerIdentity(intent.ownerId(), intent.ownerIncarnation(), intent.executionFencingToken())
                        .equals(request.getIntentExecutionOwner())) {
            throw new SecurityException("Ordinary preparation differs from its original pending write and owner");
        }
        WorkerExecutionIdentity.from(request.getOrdinaryTargetWorker());
        if (!selected.getTenantId().equals(base.key().tenant()) || !selected.getTableId().equals(base.tableId())
                || selected.getTableGeneration() != base.generation() || selected.hasBaseSnapshot()
                || !selected.getManifestRelativePath().equals(reservation.manifestRelativePath())
                || !HexFormat.of().formatHex(selected.getExactRevisionScopeSha256().toByteArray())
                        .equals(reservation.exactRevisionScopeSha256())) {
            throw new SecurityException("Ordinary preparation differs from its original exact reserved source");
        }
        requireWinners(request, intent);
    }

    private static void requireWinners(PrepareDistributedWriteRequest request, WriteCommitEntry intent) {
        var original = intent.fragments();
        if (request.getFragmentsCount() != original.size()) {
            throw new SecurityException("Ordinary preparation differs from its retained elected cohort");
        }
        for (int index = 0; index < original.size(); index++) {
            var supplied = request.getFragments(index);
            if (!supplied.getUnknownFields().asMap().isEmpty()
                    || !Arrays.equals(original.get(index), supplied.getCommitMetadata().toByteArray())
                    || !ProtocolChecksums.sha256(original.get(index)).equals(supplied.getSha256())) {
                throw new SecurityException("Ordinary preparation differs from its original durable winner bytes");
            }
            try {
                if (!LanceWriteFragment.parseFrom(original.get(index)).getTaskAttempt().equals(
                        supplied.getTaskAttempt())) {
                    throw new SecurityException("Ordinary preparation differs from its original winner attempt");
                }
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Malformed original ordinary write winner", malformed);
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

    static SourceTableKey publicationKey(Connection c, PrepareDistributedWriteRequest request) throws SQLException {
        if (!Sha256Digests.isSha256Hex(request.getCommitFingerprint())
                || !request.getInvocationId().matches("[0-9a-f]{32}")) {
            throw new IllegalArgumentException("Ordinary preparation lacks its original immutable invocation");
        }
        try (var read = c.prepareStatement("""
                SELECT tenant_id,schema_name,table_name FROM managed_source_publications
                WHERE fingerprint=? AND execution_id=? AND state IN ('PREPARING','PREPARED') FOR SHARE
                """)) {
            read.setString(1, request.getCommitFingerprint());
            read.setString(2, request.getExecutionId());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original ordinary publication is not retained");
                return new SourceTableKey(row.getString("tenant_id"),
                        new SchemaTableName(row.getString("schema_name"), row.getString("table_name")));
            }
        }
    }

    /** Look up the actual original registered process; no current host/port alias can assume its incarnation. */
    static String registeredEndpoint(Connection c, PrepareDistributedWriteRequest original) throws SQLException {
        var worker = WorkerExecutionIdentity.from(original.getOrdinaryTargetWorker());
        try (var read = c.prepareStatement("""
                SELECT host,http_port FROM worker_registry WHERE worker_id=? AND admission_domain_id=?
                    AND incarnation_id=? FOR SHARE
                """)) {
            read.setString(1, original.getOrdinaryTargetWorkerId());
            read.setString(2, worker.admissionDomainId());
            read.setString(3, worker.incarnationId());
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

    private static ExecutionOwnerIdentity ownerIdentity(String id, String incarnation, long token) {
        return ExecutionOwnerIdentity.newBuilder().setOwnerId(id).setOwnerIncarnation(incarnation)
                .setFencingToken(token).build();
    }
}
