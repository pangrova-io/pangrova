package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.catalog.LanceOrdinaryTerminalWinners;
import org.pangrova.protocol.catalog.LanceOrdinaryTerminalWinners.Winner;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.Optional;

/** Read-only terminal V156/V192 join. The finalizer receives only the original elected exact versions. */
final class JdbcLanceOrdinaryWinners {
    private JdbcLanceOrdinaryWinners() {}

    private static LanceOrdinaryTerminalWinners.Intent project(WriteCommitEntry intent) {
        return new LanceOrdinaryTerminalWinners.Intent(intent.queryId(), intent.tenantId(), intent.catalogName(),
                intent.tableName(), intent.ownerId(), intent.ownerIncarnation(), intent.executionFencingToken(),
                intent.writeMode(), intent.baseSnapshotId(), intent.writeOutputBinding(), intent.fragments());
    }

    static boolean ordinary(WriteCommitEntry intent) {
        return LanceOrdinaryTerminalWinners.ordinary(project(intent));
    }

    static LanceOrdinaryPublication require(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation) throws SQLException {
        var result = new ArrayList<LanceOrdinaryPublication.Winner>();
        var elected = LanceOrdinaryTerminalWinners.require(project(intent), reservation);
        // Every winner is validated against this same immutable output binding.
        var output = elected.get(0);
        for (var winner : elected) {
            result.add(retained(c, intent, reservation, winner));
        }
        result.sort(Comparator.comparingInt((LanceOrdinaryPublication.Winner value) ->
                value.attempt().getStageId()).thenComparingInt(value -> value.attempt().getPartitionId()));
        var baseManifest = Optional.<ExactReceipt>empty();
        if (reservation.baseSnapshot().isPresent()) {
            var accepted = reservation.baseSnapshot().orElseThrow();
            var original = JdbcLanceOrdinaryFinalSlots.appendParent(c, accepted).manifest();
            output.requireBaseReceipt(original);
            baseManifest = Optional.of(original);
        }
        var publication = new LanceOrdinaryPublication(reservation, result, intent.timestampMs(), baseManifest,
                output.operation());
        if (LanceOrdinaryPublication.updatesStableRows(publication.operation())) {
            JdbcCatalogWriteGuard.requireOrdinaryActions(intent.authorizationReceipt(), intent.writeMode(),
                    publication.appendedRows() > 0);
        }
        return publication;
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

    private static LanceOrdinaryPublication.Winner retained(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation, Winner winner)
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
            read.setString(2, winner.taskId());
            try (var row = read.executeQuery()) {
                if (!row.next()) {
                    throw new IllegalStateException("Ordinary terminal winner has no original issued owner");
                }
                var actual = requireOriginal(row, intent, reservation, winner);
                String owner = row.getString("fingerprint");
                if (row.next()) throw new IllegalStateException("Ambiguous ordinary terminal winner owner");
                return slots(c, reservation, winner, owner, actual);
            }
        }
    }

    private static PhysicalWriteIssuance requireOriginal(ResultSet row, WriteCommitEntry intent,
            SourcePublicationReservation reservation, Winner winner)
            throws SQLException {
        try {
            var actual = CanonicalJsonMapper.readValue(row.getString("physical_write_allocation"),
                    PhysicalWriteIssuance.class);
            var admitted = winner.requireAdmission(row.getBytes("admission_seal"), actual);
            if (!row.getBoolean("finished_or_retired")
                    || !admitted.fingerprint().equals(row.getString("fingerprint"))
                    || !admitted.allocation().equals(actual)
                    || !intent.ownerId().equals(row.getString("coordinator_id"))
                    || !intent.ownerIncarnation().equals(row.getString("owner_incarnation"))
                    || intent.executionFencingToken() != row.getLong("owner_fencing_token")
                    || !reservation.exactRevisionScopeSha256().equals(row.getString("worker_write_scope_sha256"))
                    || !Sha256Digests.sha256Hex(reservation.base().payload())
                            .equals(row.getString("worker_write_source_sha256"))
                    || !Sha256Digests.sha256Hex(intent.authorizationReceipt().authorizationScope())
                            .equals(row.getString("worker_write_authorization_sha256"))
                    || !intent.principal().equals(row.getString("worker_write_principal"))
                    || admitted.maximumFileBytes() != row.getLong("worker_write_file_bytes")
                    || admitted.deadlineMs() != row.getLong("worker_write_deadline_ms")) {
                throw new IllegalStateException("Ordinary terminal winner differs from its original V156 admission");
            }
            return actual;
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            throw new IllegalStateException("Malformed original ordinary terminal issuance", malformed);
        }
    }

    private static LanceOrdinaryPublication.Winner slots(Connection c, SourcePublicationReservation reservation,
            Winner winner, String owner, PhysicalWriteIssuance actual) throws SQLException {
        var data = new ArrayList<ExactReceipt>();
        ExactReceipt transaction = null;
        try (var read = c.prepareStatement("""
                SELECT * FROM write_commit_reserved_objects
                WHERE fingerprint=? ORDER BY ordinary_slot_role,COALESCE(ordinary_data_ordinal,0) FOR SHARE
                """)) {
            read.setString(1, owner);
            try (var row = read.executeQuery()) {
                while (row.next()) {
                    var receipt = receipt(row, reservation, winner);
                    switch (row.getString("ordinary_slot_role")) {
                        case "DATA" -> {
                            int ordinal = row.getInt("ordinary_data_ordinal");
                            if (winner.empty() || ordinal != data.size() || ordinal >= actual.locations().size()
                                    || !receipt.uri().equals(actual.locations().get(ordinal))
                                    || receipt.revision().sizeBytes() > winner.maximumFileBytes()) {
                                throw new IllegalStateException("Original ordinary DATA differs from its issued slot");
                            }
                            data.add(receipt);
                        }
                        case "TRANSACTION", "EMPTY_TRANSACTION" -> {
                            boolean empty = "EMPTY_TRANSACTION".equals(row.getString("ordinary_slot_role"));
                            if (winner.empty() != empty || transaction != null) {
                                throw new IllegalStateException(
                                        "Ordinary transaction differs from its original cohort");
                            }
                            winner.requireTransaction(receipt);
                            transaction = receipt;
                        }
                        default -> throw new IllegalStateException("Original ordinary winner has no typed slot role");
                    }
                }
            }
        }
        if (winner.empty() != data.isEmpty() || transaction == null) {
            throw new IllegalStateException("Ordinary terminal winner requires its independently verified slots");
        }
        return winner.retained(data, transaction);
    }

    private static ExactReceipt receipt(ResultSet row, SourcePublicationReservation reservation,
            Winner winner) throws SQLException {
        var catalog = winner.deployment();
        var key = reservation.base().key();
        String scope = reservation.exactRevisionScopeSha256();
        var provider = StorageObjectScope.requireRemoteProvider(reservation.base().datasetUri());
        if (!"VERIFIED".equals(row.getString("state")) || !provider.name().equals(row.getString("provider"))
                || !reservation.executionId().equals(row.getString("execution_id"))
                || !key.tenant().equals(row.getString("tenant_id"))
                || !catalog.catalog().equals(row.getString("catalog_name"))
                || !catalog.incarnation().equals(row.getString("catalog_incarnation"))
                || catalog.revision() != row.getLong("catalog_revision")
                || !key.table().schema().equals(row.getString("schema_name"))
                || !key.table().table().equals(row.getString("table_name"))
                || !winner.datasetUri().equals(row.getString("table_root"))
                || !scope.equals(row.getString("storage_scope"))) {
            throw new IllegalStateException("Ordinary terminal file differs from its original verified scope");
        }
        return new ExactReceipt(row.getString("uri"), new ExactObjectRevision(provider, scope,
                row.getString("object_key"), row.getString("object_version"), row.getLong("bytes")),
                HexFormat.of().formatHex(row.getBytes("sha256")));
    }
}
