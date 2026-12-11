package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.task.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.write.NativeWriteBinder;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;

/** Read-only terminal V156/V192 join. The finalizer receives only the original elected exact versions. */
final class JdbcLanceOrdinaryWinners {
    private JdbcLanceOrdinaryWinners() {}

    private static LanceWriteBinding binding(WriteCommitEntry intent) {
        try {
            var output = WriteOutputBinding.parseFrom(intent.writeOutputBinding());
            return output.hasLance() ? output.getLance() : LanceWriteBinding.getDefaultInstance();
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Malformed durable source output", malformed);
        }
    }

    static boolean ordinary(WriteCommitEntry intent) {
        var lance = binding(intent);
        return lance.hasOrdinaryFile() && lance.getDatasetUri().startsWith("oss://");
    }

    static LanceOrdinaryPublication require(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation) throws SQLException {
        var lance = binding(intent);
        var base = reservation.base();
        if (!ordinary(intent) || lance.getOperation() != LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE
                || !"INSERT".equals(intent.writeMode()) || intent.baseSnapshotId() != 0 || base.version() != 0
                || lance.getExpectedReadVersion() != 0 || lance.hasBaseSnapshot() || lance.hasOriginalInputAllocation()
                || lance.hasOriginalInputTask() || lance.getOrdinaryFile().hasTaskAttempt()
                || !lance.getOrdinaryFile().getDataUri().isEmpty() || !lance.getDatasetUri().equals(base.datasetUri())
                || !Arrays.equals(base.schemaSha256(), lance.getSchemaFenceSha256().getDigest().toByteArray())
                || intent.fragments().isEmpty() || intent.fragments().size() > LanceOrdinaryPublication.MAX_WINNERS) {
            throw new IllegalStateException("Ordinary finalizer requires its bounded original initial CREATE");
        }
        var result = new ArrayList<LanceOrdinaryPublication.Winner>();
        for (var bytes : intent.fragments()) {
            var winner = parse(bytes);
            requireFragment(intent, lance, winner);
            result.add(retained(c, intent, reservation, lance, winner));
        }
        result.sort(Comparator.comparingInt((LanceOrdinaryPublication.Winner value) ->
                value.attempt().getStageId()).thenComparingInt(value -> value.attempt().getPartitionId()));
        return new LanceOrdinaryPublication(reservation, result, intent.timestampMs());
    }

    static void enrollPublication(Connection c, LanceOrdinaryPublication publication) throws SQLException {
        String fingerprint = publication.reservation().fingerprint();
        try (var insert = c.prepareStatement("""
                INSERT INTO iceberg_object_owners(fingerprint,ordinary_publication_fingerprint)
                SELECT ?,? WHERE NOT EXISTS (SELECT 1 FROM iceberg_object_owners WHERE fingerprint=?)
                """)) {
            insert.setString(1, fingerprint);
            insert.setString(2, fingerprint);
            insert.setString(3, fingerprint);
            insert.executeUpdate();
        }
        try (var read = c.prepareStatement("""
                SELECT ordinary_publication_fingerprint FROM iceberg_object_owners
                WHERE fingerprint=? FOR SHARE
                """)) {
            read.setString(1, fingerprint);
            try (var row = read.executeQuery()) {
                if (!row.next() || !fingerprint.equals(row.getString(1))) {
                    throw new IllegalStateException("Final metadata owner differs from the original publication");
                }
            }
        }
    }

    private static LanceWriteFragment parse(byte[] bytes) {
        try {
            if (bytes.length == 0 || bytes.length > 64 * 1024) {
                throw new IllegalArgumentException("Ordinary terminal winner exceeds its original bound");
            }
            var result = LanceWriteFragment.parseFrom(bytes);
            if (!Arrays.equals(bytes, result.toByteArray())) {
                throw new IllegalArgumentException("Ordinary terminal winner is not its canonical receipt");
            }
            return result;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed ordinary terminal winner", malformed);
        }
    }

    private static void requireFragment(WriteCommitEntry intent, LanceWriteBinding lance, LanceWriteFragment winner) {
        var attempt = winner.getTaskAttempt();
        var reference = winner.getTransaction();
        if (!winner.getUnknownFields().asMap().isEmpty() || !reference.getUnknownFields().asMap().isEmpty()
                || winner.getContractVersion() != 2 || !winner.hasTaskAttempt()
                || !attempt.hasWorkerExecutionIdentity() || !attempt.hasExecutionOwner()
                || !attempt.getQueryOrJobId().equals(intent.queryId())
                || !attempt.getExecutionOwner().getOwnerId().equals(intent.ownerId())
                || !attempt.getExecutionOwner().getOwnerIncarnation().equals(intent.ownerIncarnation())
                || attempt.getExecutionOwner().getFencingToken() != intent.executionFencingToken()
                || !winner.getWriteId().equals(lance.getWriteId())
                || !winner.getDatasetUri().equals(lance.getDatasetUri())
                || winner.getOperation() != lance.getOperation() || winner.getReadVersion() != 0
                || !winner.getSchemaFenceSha256().equals(lance.getSchemaFenceSha256().getDigest())
                || winner.getRowsWritten() <= 0 || winner.getInputBytes() < 0
                || !winner.hasTransaction() || !reference.hasExactRevision() || !reference.getS3VersionId().isEmpty()
                || !reference.getTaskAttempt().equals(attempt) || !reference.getTenantId().equals(intent.tenantId())
                || !reference.getWriteId().equals(lance.getWriteId())
                || !reference.getGeneration().equals(lance.getGeneration())
                || reference.getSha256().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || reference.getSha256().getDigest().size() != 32 || reference.getSizeBytes() <= 0
                || reference.getSizeBytes() > lance.getOrdinaryFile().getMaximumTransactionBytes()) {
            throw new IllegalStateException("Ordinary winner differs from its durable original CREATE");
        }
    }

    private static LanceOrdinaryPublication.Winner retained(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation, LanceWriteBinding lance, LanceWriteFragment winner)
            throws SQLException {
        try (var read = c.prepareStatement("""
                SELECT i.admission_seal,i.physical_write_allocation,i.coordinator_id,i.owner_incarnation,
                       i.owner_fencing_token,o.*, (i.retired OR EXISTS (
                        SELECT 1 FROM task_state_journal t
                        WHERE t.query_id=i.query_id AND t.task_id=i.task_id AND t.worker_id=i.worker_id
                        AND t.coordinator_id=i.coordinator_id AND t.owner_incarnation=i.owner_incarnation
                        AND t.owner_fencing_token=i.owner_fencing_token AND t.state='FINISHED' AND t.report_sequence>0
                       )) AS finished_or_retired
                FROM physical_write_issuance_inventory i
                JOIN iceberg_object_owners o ON o.worker_write_issuance_event=i.event_id
                WHERE i.query_id=? AND i.task_id=? FOR SHARE OF o
                """)) {
            read.setString(1, intent.queryId());
            read.setString(2, winner.getTaskAttempt().getTaskId());
            try (var row = read.executeQuery()) {
                if (!row.next()) {
                    throw new IllegalStateException("Ordinary terminal winner has no original issued owner");
                }
                requireOriginal(row, intent, reservation, lance, winner);
                String owner = row.getString("fingerprint");
                if (row.next()) throw new IllegalStateException("Ambiguous ordinary terminal winner owner");
                return slots(c, reservation, lance, winner, owner);
            }
        }
    }

    private static void requireOriginal(ResultSet row, WriteCommitEntry intent,
            SourcePublicationReservation reservation, LanceWriteBinding lance, LanceWriteFragment winner)
            throws SQLException {
        try {
            byte[] sealBytes = row.getBytes("admission_seal");
            var seal = TaskAdmissionSealRequest.parseFrom(sealBytes);
            var attempt = winner.getTaskAttempt();
            CanonicalTaskAdmissionSeals.validate(seal, attempt.getTaskId());
            var catalog = lance.getCatalog();
            var prefix = NativeWriteBinder.attemptPrefix(lance.getAllocationStagingPrefix(), attempt);
            var name = prefix.substring(prefix.lastIndexOf('/') + 1);
            String uri = lance.getDatasetUri() + "/data/" + name + ".lance";
            var file = lance.getOrdinaryFile().toBuilder().setTaskAttempt(attempt).setDataUri(uri).build();
            var expected = new PhysicalWriteIssuance(intent.tenantId(), catalog.getConnectorProvider(),
                    catalog.getCatalogName(), catalog.getCatalogIncarnationId(), catalog.getCatalogRevision(),
                    intent.catalogName() + "." + intent.tableName(),
                    HexFormat.of().formatHex(lance.getOutputHandle().getPayloadChecksum().getDigest().toByteArray()),
                    0, lance.getWriteId(), lance.getGeneration(), uri, Sha256Digests.sha256Hex(file.toByteArray()),
                    List.of(), new PhysicalWriteIssuance.OrdinaryTransaction(lance.getDatasetUri() + "/" + prefix,
                            file.getMaximumTransactionBytes()));
            var actual = CanonicalJsonMapper.readValue(row.getString("physical_write_allocation"),
                    PhysicalWriteIssuance.class);
            if (!row.getBoolean("finished_or_retired") || !seal.getAttempt().equals(attempt)
                    || !Sha256Digests.sha256Hex(sealBytes).equals(row.getString("fingerprint"))
                    || !expected.equals(actual)
                    || !intent.ownerId().equals(row.getString("coordinator_id"))
                    || !intent.ownerIncarnation().equals(row.getString("owner_incarnation"))
                    || intent.executionFencingToken() != row.getLong("owner_fencing_token")
                    || !reservation.exactRevisionScopeSha256().equals(row.getString("worker_write_scope_sha256"))
                    || !Sha256Digests.sha256Hex(reservation.base().payload())
                            .equals(row.getString("worker_write_source_sha256"))
                    || !Sha256Digests.sha256Hex(intent.authorizationReceipt().authorizationScope())
                            .equals(row.getString("worker_write_authorization_sha256"))
                    || !intent.principal().equals(row.getString("worker_write_principal"))
                    || file.getMaximumFileBytes() != row.getLong("worker_write_file_bytes")
                    || seal.getDeadlineEpochMs() != row.getLong("worker_write_deadline_ms")) {
                throw new IllegalStateException("Ordinary terminal winner differs from its original V156 admission");
            }
        } catch (com.fasterxml.jackson.core.JsonProcessingException | InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Malformed original ordinary terminal issuance", malformed);
        }
    }

    private static LanceOrdinaryPublication.Winner slots(Connection c, SourcePublicationReservation reservation,
            LanceWriteBinding lance, LanceWriteFragment winner, String owner) throws SQLException {
        ExactReceipt data = null;
        ExactReceipt transaction = null;
        var reference = winner.getTransaction();
        String prefix = NativeWriteBinder.attemptPrefix(lance.getAllocationStagingPrefix(), winner.getTaskAttempt());
        String name = prefix.substring(prefix.lastIndexOf('/') + 1);
        String checksum = HexFormat.of().formatHex(reference.getSha256().getDigest().toByteArray());
        String relative = prefix + "/transaction-" + checksum + ".pb";
        try (var read = c.prepareStatement("""
                SELECT * FROM write_commit_reserved_objects
                WHERE fingerprint=? ORDER BY ordinary_slot_role FOR SHARE
                """)) {
            read.setString(1, owner);
            try (var row = read.executeQuery()) {
                while (row.next()) {
                    var receipt = receipt(row, reservation, lance);
                    switch (row.getString("ordinary_slot_role")) {
                        case "DATA" -> {
                            if (data != null
                                    || !receipt.uri().equals(lance.getDatasetUri() + "/data/" + name + ".lance")
                                    || receipt.revision().sizeBytes() > lance.getOrdinaryFile().getMaximumFileBytes()) {
                                throw new IllegalStateException("Original ordinary DATA differs from its issued slot");
                            }
                            data = receipt;
                        }
                        case "TRANSACTION" -> {
                            if (transaction != null || !relative.equals(reference.getRelativeObjectKey())
                                    || !receipt.uri().equals(lance.getDatasetUri() + "/" + relative)
                                    || !receipt.sha256().equals(checksum) || reference.getSizeBytes()
                                    != receipt.revision().sizeBytes()
                                    || !receipt.revision().equals(
                                            ObjectRevisionCodec.decode(reference.getExactRevision()))) {
                                throw new IllegalStateException(
                                        "Original ordinary TRANSACTION differs from its elected receipt");
                            }
                            transaction = receipt;
                        }
                        default -> throw new IllegalStateException("Original ordinary winner has no typed slot role");
                    }
                }
            }
        }
        if (data == null || transaction == null) {
            throw new IllegalStateException("Ordinary terminal winner requires both independently verified slots");
        }
        return new LanceOrdinaryPublication.Winner(winner.getTaskAttempt(), data, transaction, winner.getRowsWritten(),
                winner.getInputBytes());
    }

    private static ExactReceipt receipt(ResultSet row, SourcePublicationReservation reservation,
            LanceWriteBinding lance) throws SQLException {
        var catalog = lance.getCatalog();
        var key = reservation.base().key();
        String scope = reservation.exactRevisionScopeSha256();
        if (!"VERIFIED".equals(row.getString("state")) || !"OSS".equals(row.getString("provider"))
                || !reservation.executionId().equals(row.getString("execution_id"))
                || !key.tenant().equals(row.getString("tenant_id"))
                || !catalog.getCatalogName().equals(row.getString("catalog_name"))
                || !catalog.getCatalogIncarnationId().equals(row.getString("catalog_incarnation"))
                || catalog.getCatalogRevision() != row.getLong("catalog_revision")
                || !key.table().schema().equals(row.getString("schema_name"))
                || !key.table().table().equals(row.getString("table_name"))
                || !lance.getDatasetUri().equals(row.getString("table_root"))
                || !scope.equals(row.getString("storage_scope"))) {
            throw new IllegalStateException("Ordinary terminal file differs from its original verified scope");
        }
        return new ExactReceipt(row.getString("uri"), new ExactObjectRevision(StorageType.OSS, scope,
                row.getString("object_key"), row.getString("object_version"), row.getLong("bytes")),
                HexFormat.of().formatHex(row.getBytes("sha256")));
    }
}
