package org.pangrova.persistence.file.postgresql.importing;

import org.pangrova.persistence.file.postgresql.importing.enums.StageOriginalReceiptKind;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.persistence.jdbc.api.JdbcConnectionSource;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

/** Receipt-only evidence custody. No current execution authority, storage accessor or selection operation. */
final class JdbcStageOriginalReceipts {
    private JdbcStageOriginalReceipts() {}

    /** Created only by the live transaction that commits the exact original issuance projection. */
    record Custody(StageExactPublication.Reservation reservation, String nonce, UUID eventId) {}

    record Enrolled<T>(T value, Optional<Custody> custody) {}

    static boolean enrolled(Connection connection, UUID publication) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT late_receipt_cohort FROM stage_import_exact_publication_reservations WHERE publication_id=?
                """)) {
            query.setObject(1, publication);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw JdbcStageImportStore.denied();
                return rows.getBoolean(1);
            }
        }
    }

    static Custody capture(Connection connection, StageExactPublication.Reservation reservation, String nonce,
            StageImportAccess.OriginalIssuance issued) throws SQLException {
        byte[] seal = issued.admissionSeal();
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_exact_receipt_issuances(publication_id,origin_nonce_sha256,
                    issued_event_id,admission_sha256,admission_seal,seal_sha256) VALUES(?,?,?,?,?,?)
                """)) {
            insert.setObject(1, reservation.publicationId());
            insert.setString(2, nonce);
            insert.setObject(3, issued.eventId());
            insert.setString(4, issued.admissionSha256());
            insert.setBytes(5, seal);
            insert.setString(6, Sha256Digests.sha256Hex(seal));
            if (insert.executeUpdate() != 1) throw JdbcStageImportStore.denied();
        }
        return new Custody(reservation, nonce, issued.eventId());
    }

    /** Rechecks the same enrolled original issue for an active, cross-process single PUT command. */
    static void requireActive(Connection connection, StageExactPublication.Reservation reservation, String nonce,
            StageImportAccess.OriginalIssuance issued) throws SQLException {
        byte[] seal = issued.admissionSeal();
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_exact_receipt_issuances
                WHERE publication_id=? AND origin_nonce_sha256=? AND issued_event_id=?
                    AND admission_sha256=? AND admission_seal=? AND seal_sha256=?
                """)) {
            query.setObject(1, reservation.publicationId());
            query.setString(2, nonce);
            query.setObject(3, issued.eventId());
            query.setString(4, issued.admissionSha256());
            query.setBytes(5, seal);
            query.setString(6, Sha256Digests.sha256Hex(seal));
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw JdbcStageImportStore.denied();
            }
        }
    }

    /** Only package-private factories consume the actual producer's typed original response. */
    record Observation(StageExactPublication.Reservation reservation, StageOriginalReceiptKind kind, int partNumber,
                       Long partOffset, Long partSize, String uploadId, String etag, String version) {
        static Observation single(StageExactPublication.OriginalAcknowledgement original) {
            return new Observation(original.reservation(), StageOriginalReceiptKind.SINGLE_PUT, 0, null, null, null,
                null,
                    original.revision().versionId());
        }

        static Observation upload(StageExactMultipartPublication.OriginalUpload original) {
            return new Observation(original.reservation(), StageOriginalReceiptKind.MULTIPART_INIT, 0, null, null,
                    original.upload().uploadId(), null, null);
        }

        static Observation part(StageExactMultipartPublication.OriginalPart original) {
            return new Observation(original.reservation(), StageOriginalReceiptKind.PART, original.part().number(),
                    original.part().offset(), original.part().length(), original.upload().uploadId(),
                    original.receipt().etag(), null);
        }

        static Observation complete(StageExactMultipartPublication.OriginalCompletion original) {
            return new Observation(original.acknowledgement().reservation(), StageOriginalReceiptKind.COMPLETE, 0,
                null, null,
                    original.upload().uploadId(), null, original.acknowledgement().revision().versionId());
        }
    }

    /** This sink is reachable only through the in-process original issuance custody, never a ticket endpoint. */
    static void retain(JdbcConnectionSource connections, Custody custody, Observation observation) {
        if (!custody.reservation().equals(observation.reservation())) throw JdbcStageImportStore.denied();
        try (var connection = connections.open()) {
            connection.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockPublication(connection);
                if (requireOriginalNonCurrent(connection, custody)
                        && !alreadyDurable(connection, observation)) {
                    insert(connection, custody, observation);
                    requireRetained(connection, custody, observation);
                }
                connection.commit();
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot retain joined original Stage observation", failure);
        }
    }

    private static boolean requireOriginalNonCurrent(Connection connection, Custody custody) throws SQLException {
        var reservation = custody.reservation();
        var target = reservation.target();
        try (var query = connection.prepareStatement("""
                SELECT a.closed_result_sha256 IS NOT NULL OR
                    a.deadline_epoch_ms<=extract(epoch FROM clock_timestamp())*1000 OR NOT EXISTS(
                        SELECT 1 FROM execution_anchor e WHERE e.execution_id=a.execution_id
                            AND e.owner_id=a.owner_id AND e.owner_incarnation=a.owner_incarnation
                            AND e.fencing_token=a.owner_fencing_token AND e.expires_at>clock_timestamp())
                FROM stage_import_exact_publication_reservations r
                JOIN stage_import_manifests m ON m.import_id=r.import_id
                JOIN stage_import_exact_receipt_issuances i ON i.publication_id=r.publication_id
                JOIN stage_import_copy_admissions a ON a.nonce_sha256=i.origin_nonce_sha256
                WHERE r.publication_id=? AND i.origin_nonce_sha256=? AND i.issued_event_id=?
                  AND r.late_receipt_cohort AND a.redeemed AND a.import_id=r.import_id
                  AND a.source_sha256=r.source_sha256 AND r.source_sha256=? AND r.blob_tenant_scope=?
                  AND r.content_sha256=? AND r.content_bytes=? AND r.backend_sha256=?
                  AND r.provider=? AND r.scope_sha256=? AND r.object_key=? AND r.transfer_kind=?
                FOR UPDATE OF m
                """)) {
            int column = 1;
            query.setObject(column++, reservation.publicationId());
            query.setString(column++, custody.nonce());
            query.setObject(column++, custody.eventId());
            query.setString(column++, reservation.content().sourceSha256());
            query.setString(column++, reservation.content().object().tenantScope());
            query.setString(column++, reservation.content().object().checksum());
            query.setLong(column++, reservation.content().object().size());
            query.setString(column++, reservation.content().backendSha256());
            query.setString(column++, target.provider().name());
            query.setString(column++, target.scopeSha256());
            query.setString(column++, target.objectKey());
            query.setString(column++, reservation.transferKind().name());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw JdbcStageImportStore.denied();
                return rows.getBoolean(1);
            }
        }
    }

    /** An ambiguous active DB commit may already have retained the same original ACK. Never duplicate or replace it. */
    private static boolean alreadyDurable(Connection connection, Observation observation) throws SQLException {
        String sql = switch (observation.kind()) {
            case SINGLE_PUT, COMPLETE -> """
                    SELECT version_id FROM stage_import_exact_publication_acks WHERE publication_id=?
                    """;
            case MULTIPART_INIT -> """
                    SELECT upload_id FROM stage_import_exact_multipart_uploads WHERE publication_id=?
                    """;
            case PART -> """
                    SELECT etag FROM stage_import_exact_multipart_part_acks
                    WHERE publication_id=? AND part_number=?
                    """;
        };
        String value = switch (observation.kind()) {
            case SINGLE_PUT, COMPLETE -> observation.version();
            case MULTIPART_INIT -> observation.uploadId();
            case PART -> observation.etag();
        };
        try (var query = connection.prepareStatement(sql)) {
            query.setObject(1, observation.reservation().publicationId());
            if (observation.kind() == StageOriginalReceiptKind.PART) query.setInt(2, observation.partNumber());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return false;
                if (!value.equals(rows.getString(1))) throw JdbcStageImportStore.denied();
                return true;
            }
        }
    }

    private static void insert(Connection connection, Custody custody, Observation observation) throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_exact_late_observations(publication_id,origin_nonce_sha256,
                    operation_kind,part_number,part_offset_bytes,part_size_bytes,upload_id,part_etag,version_id)
                VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(publication_id,operation_kind,part_number) DO NOTHING
                """)) {
            bind(insert, custody, observation);
            insert.executeUpdate();
        }
    }

    private static void requireRetained(Connection connection, Custody custody, Observation observation)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_exact_late_observations
                WHERE publication_id=? AND origin_nonce_sha256=? AND operation_kind=? AND part_number=?
                  AND part_offset_bytes IS NOT DISTINCT FROM ? AND part_size_bytes IS NOT DISTINCT FROM ?
                  AND upload_id IS NOT DISTINCT FROM ? AND part_etag IS NOT DISTINCT FROM ?
                  AND version_id IS NOT DISTINCT FROM ?
                """)) {
            bind(query, custody, observation);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw JdbcStageImportStore.denied();
            }
        }
    }

    private static void bind(java.sql.PreparedStatement statement, Custody custody, Observation observation)
            throws SQLException {
        statement.setObject(1, custody.reservation().publicationId());
        statement.setString(2, custody.nonce());
        statement.setString(3, observation.kind().name());
        statement.setInt(4, observation.partNumber());
        statement.setObject(5, observation.partOffset(), java.sql.Types.BIGINT);
        statement.setObject(6, observation.partSize(), java.sql.Types.BIGINT);
        statement.setString(7, observation.uploadId());
        statement.setString(8, observation.etag());
        statement.setString(9, observation.version());
    }
}
