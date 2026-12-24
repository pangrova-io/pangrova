package org.pangrova.persistence.file.postgresql.importing;

import org.pangrova.file.api.importing.enums.StageTransferKind;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Optional;
import java.util.UUID;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.filesystem.api.object.UploadedPart;

/** Immutable exact multipart evidence rows, called only within the original Stage transaction. */
final class JdbcStageExactMultipartRows {
    private JdbcStageExactMultipartRows() {}

    record Recovery(StageExactMultipartPublication.State state, String predecessorNonce) {}

    static void requireUnusedCustodian(Connection connection, String nonce) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_exact_multipart_custody WHERE custodian_nonce_sha256=?
                """)) {
            query.setString(1, nonce);
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw JdbcStageImportStore.denied();
            }
        }
    }

    static void reserve(Connection connection, StageImportManifest manifest, String nonce,
            StageExactPublication.Reservation reservation, StageExactMultipartPublication.Plan plan,
            boolean retainLate) throws SQLException {
        var target = reservation.target();
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(connection, java.util.List.of(
                new PackRegistration(target.provider().name(), target.objectKey(), null)));
        String sql = retainLate ? """
                INSERT INTO stage_import_exact_publication_reservations(
                    publication_id,import_id,source_sha256,tenant_id,blob_tenant_scope,content_sha256,
                    content_bytes,backend_sha256,origin_nonce_sha256,provider,scope_sha256,object_key,
                    transfer_kind,multipart_part_bytes,multipart_part_count,late_receipt_cohort)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'MULTIPART',?,?,TRUE) ON CONFLICT(origin_nonce_sha256) DO NOTHING
                """ : """
                INSERT INTO stage_import_exact_publication_reservations(
                    publication_id,import_id,source_sha256,tenant_id,blob_tenant_scope,content_sha256,
                    content_bytes,backend_sha256,origin_nonce_sha256,provider,scope_sha256,object_key,
                    transfer_kind,multipart_part_bytes,multipart_part_count)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'MULTIPART',?,?) ON CONFLICT(origin_nonce_sha256) DO NOTHING
                """;
        try (var insert = connection.prepareStatement(sql)) {
            int column = JdbcStageExactPublicationRows.bindReservation(insert, manifest, nonce, reservation);
            insert.setLong(column++, plan.partBytes());
            insert.setInt(column, plan.partCount());
            requireOne(insert.executeUpdate());
        }
    }

    static void custody(Connection connection, StageExactPublication.Reservation reservation,
            String nonce, String predecessor) throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_exact_multipart_custody(
                    publication_id,custodian_nonce_sha256,predecessor_nonce_sha256)
                VALUES(?,?,?) ON CONFLICT(custodian_nonce_sha256) DO NOTHING
                """)) {
            insert.setObject(1, reservation.publicationId());
            insert.setString(2, nonce);
            insert.setString(3, predecessor);
            requireOne(insert.executeUpdate());
        }
    }

    static Optional<Recovery> resumable(Connection connection, StageImportManifest manifest,
            StageImportManifest.CopyReceipt content, ObjectLocation destination) throws SQLException {
        // Exact durable original receipts only, never provider state discovered through HEAD/listing.
        try (var query = connection.prepareStatement("""
                SELECT r.publication_id,r.provider,r.scope_sha256,r.object_key,r.content_bytes,
                       r.multipart_part_bytes,r.multipart_part_count,u.upload_id,previous.nonce_sha256,a.version_id
                FROM stage_import_exact_publication_reservations r
                JOIN stage_import_exact_multipart_uploads u USING(publication_id)
                JOIN stage_import_copy_admissions previous
                    ON previous.nonce_sha256=stage_exact_multipart_head(r.publication_id)
                LEFT JOIN stage_import_exact_publication_acks a USING(publication_id)
                WHERE r.import_id=? AND r.source_sha256=? AND r.tenant_id=? AND r.blob_tenant_scope=?
                  AND r.content_sha256=? AND r.content_bytes=? AND r.backend_sha256=?
                  AND r.transfer_kind='MULTIPART' AND previous.closed_kind='PREDECESSOR_SEAL'
                  AND NOT previous.closed_succeeded AND NOT stage_exact_multipart_pending_part(r.publication_id)
                  AND (a.version_id IS NOT NULL OR NOT EXISTS(
                    SELECT 1 FROM stage_import_exact_multipart_complete_intents c
                    WHERE c.publication_id=r.publication_id))
                ORDER BY (a.version_id IS NOT NULL) DESC,r.reserved_at DESC,r.publication_id DESC LIMIT 1
                """)) {
            query.setObject(1, manifest.importId());
            query.setString(2, content.sourceSha256());
            query.setString(3, manifest.tenantId());
            query.setString(4, content.object().tenantScope());
            query.setString(5, content.object().checksum());
            query.setLong(6, content.object().size());
            query.setString(7, content.backendSha256());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                var id = rows.getObject(1, UUID.class);
                var target = new ExactObjectRevision.Target(StorageType.valueOf(rows.getString(2)),
                        rows.getString(3), rows.getString(4), rows.getLong(5));
                String path = StageExactPublication.publicationPath(id, content);
                if (!destination.exactTarget(path, content.object().size()).equals(target)) {
                    throw JdbcStageImportStore.denied();
                }
                var reservation = new StageExactPublication.Reservation(id, content, path, target,
                        StageTransferKind.MULTIPART);
                var plan = new StageExactMultipartPublication.Plan(target.sizeBytes(), rows.getLong(6), rows.getInt(7));
                var upload = new ReservedMultipartUpload(target, rows.getString(8));
                String predecessor = rows.getString(9);
                var completed = Optional.ofNullable(rows.getString(10)).map(target::acknowledged);
                var state = new StageExactMultipartPublication.State(reservation, plan, Optional.of(upload),
                        acknowledgedPrefix(connection, id, plan), completed);
                return Optional.of(new Recovery(state, predecessor));
            }
        }
    }

    static void requireReservation(Connection connection, StageImportManifest manifest, String nonce,
            StageExactPublication.Reservation reservation) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_exact_publication_reservations
                WHERE publication_id=? AND import_id=? AND source_sha256=? AND tenant_id=?
                  AND blob_tenant_scope=? AND content_sha256=? AND content_bytes=? AND backend_sha256=?
                  AND stage_exact_multipart_head(publication_id)=? AND provider=? AND scope_sha256=? AND object_key=?
                  AND transfer_kind='MULTIPART'
                """)) {
            JdbcStageExactPublicationRows.bindReservation(query, manifest, nonce, reservation);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw JdbcStageImportStore.denied();
            }
        }
    }

    static void acknowledgeUpload(Connection connection, String nonce,
            StageExactPublication.Reservation reservation, ReservedMultipartUpload upload) throws SQLException {
        requireUploadTarget(reservation, upload);
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_exact_multipart_uploads(publication_id,custodian_nonce_sha256,upload_id)
                VALUES(?,?,?) ON CONFLICT(publication_id) DO NOTHING
                """)) {
            insert.setObject(1, reservation.publicationId());
            insert.setString(2, nonce);
            insert.setString(3, upload.uploadId());
            insert.executeUpdate();
        }
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_exact_multipart_uploads
                WHERE publication_id=? AND custodian_nonce_sha256=? AND upload_id=?
                """)) {
            query.setObject(1, reservation.publicationId());
            query.setString(2, nonce);
            query.setString(3, upload.uploadId());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw JdbcStageImportStore.denied();
            }
        }
    }

    private static void requireUploadTarget(StageExactPublication.Reservation reservation,
            ReservedMultipartUpload upload) {
        if (!reservation.target().equals(upload.target())) throw JdbcStageImportStore.denied();
    }

    static void requireUpload(Connection connection, StageExactPublication.Reservation reservation,
            ReservedMultipartUpload upload) throws SQLException {
        requireUploadTarget(reservation, upload);
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_exact_multipart_uploads WHERE publication_id=? AND upload_id=?
                """)) {
            query.setObject(1, reservation.publicationId());
            query.setString(2, upload.uploadId());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw JdbcStageImportStore.denied();
            }
        }
    }

    static void issuePart(Connection connection, String nonce, StageExactPublication.Reservation reservation,
            StageExactMultipartPublication.Part part) throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_exact_multipart_part_intents(
                    publication_id,part_number,custodian_nonce_sha256,offset_bytes,size_bytes)
                VALUES(?,?,?,?,?) ON CONFLICT(publication_id,part_number) DO NOTHING
                """)) {
            insert.setObject(1, reservation.publicationId());
            insert.setInt(2, part.number());
            insert.setString(3, nonce);
            insert.setLong(4, part.offset());
            insert.setLong(5, part.length());
            requireOne(insert.executeUpdate());
        }
    }

    static void acknowledgePart(Connection connection, String nonce,
            StageExactPublication.Reservation reservation, ReservedMultipartUpload upload,
            StageExactMultipartPublication.Part part, UploadedPart receipt) throws SQLException {
        requireUpload(connection, reservation, upload);
        var plan = StageExactMultipartPublication.Plan.of(reservation.target().sizeBytes());
        if (!plan.part(part.number()).equals(part) || receipt.partNumber() != part.number()
                || receipt.size() != part.length()) throw JdbcStageImportStore.denied();
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_exact_multipart_part_acks(
                    publication_id,part_number,custodian_nonce_sha256,etag)
                VALUES(?,?,?,?) ON CONFLICT(publication_id,part_number) DO NOTHING
                """)) {
            insert.setObject(1, reservation.publicationId());
            insert.setInt(2, part.number());
            insert.setString(3, nonce);
            insert.setString(4, receipt.etag());
            insert.executeUpdate();
        }
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_exact_multipart_part_acks a
                JOIN stage_import_exact_multipart_part_intents i
                    USING(publication_id,part_number,custodian_nonce_sha256)
                WHERE a.publication_id=? AND a.part_number=? AND a.custodian_nonce_sha256=?
                  AND a.etag=? AND i.offset_bytes=? AND i.size_bytes=?
                """)) {
            query.setObject(1, reservation.publicationId());
            query.setInt(2, part.number());
            query.setString(3, nonce);
            query.setString(4, receipt.etag());
            query.setLong(5, part.offset());
            query.setLong(6, part.length());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw JdbcStageImportStore.denied();
            }
        }
    }

    static void freezeCompletion(Connection connection, String nonce,
            StageExactPublication.Reservation reservation) throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_exact_multipart_complete_intents(publication_id,custodian_nonce_sha256)
                VALUES(?,?) ON CONFLICT(publication_id) DO NOTHING
                """)) {
            insert.setObject(1, reservation.publicationId());
            insert.setString(2, nonce);
            requireOne(insert.executeUpdate());
        }
    }

    /** No full receipt materialization merely to locate the next untouched planned window. */
    private static int acknowledgedPrefix(Connection connection, UUID id, StageExactMultipartPublication.Plan plan)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT count(*),min(a.part_number),max(a.part_number),
                    COALESCE(bool_and(i.offset_bytes=(a.part_number-1)::bigint*?
                        AND i.size_bytes=LEAST(?,?-i.offset_bytes)),TRUE)
                FROM stage_import_exact_multipart_part_acks a
                JOIN stage_import_exact_multipart_part_intents i
                    USING(publication_id,part_number,custodian_nonce_sha256)
                WHERE a.publication_id=?
                """)) {
            query.setLong(1, plan.partBytes());
            query.setLong(2, plan.partBytes());
            query.setLong(3, plan.sizeBytes());
            query.setObject(4, id);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw JdbcStageImportStore.denied();
                long count = rows.getLong(1);
                if (count > plan.partCount() || (count != 0 && (rows.getInt(2) != 1
                        || rows.getInt(3) != count)) || !rows.getBoolean(4)) throw JdbcStageImportStore.denied();
                return Math.toIntExact(count);
            }
        }
    }

    /** Only the current original completion-intent custodian may page the immutable frozen receipts. */
    static StageExactMultipartPublication.PartPage completionParts(Connection connection, String nonce,
            StageExactPublication.Reservation reservation, int afterPart, int maxItems) throws SQLException {
        var plan = StageExactMultipartPublication.Plan.of(reservation.target().sizeBytes());
        if (afterPart < 0 || afterPart > plan.partCount() || maxItems < 1
                || maxItems > StageExactMultipartPublication.MAX_PAGE_ITEMS) {
            throw new IllegalArgumentException("Invalid Stage multipart part cursor or limit");
        }
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_exact_multipart_complete_intents
                WHERE publication_id=? AND custodian_nonce_sha256=?
                """)) {
            query.setObject(1, reservation.publicationId());
            query.setString(2, nonce);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw JdbcStageImportStore.denied();
            }
        }
        try (var query = connection.prepareStatement("""
                SELECT a.part_number,a.etag,i.size_bytes FROM stage_import_exact_multipart_part_acks a
                JOIN stage_import_exact_multipart_part_intents i
                    USING(publication_id,part_number,custodian_nonce_sha256)
                WHERE a.publication_id=? AND a.part_number>? ORDER BY a.part_number LIMIT ?
                """)) {
            query.setObject(1, reservation.publicationId());
            query.setInt(2, afterPart);
            query.setInt(3, maxItems);
            var parts = new ArrayList<UploadedPart>();
            try (var rows = query.executeQuery()) {
                while (rows.next()) parts.add(new UploadedPart(rows.getInt(1), rows.getString(2), rows.getLong(3)));
            }
            if (parts.size() != Math.min(maxItems, plan.partCount() - afterPart)) throw JdbcStageImportStore.denied();
            return StageExactMultipartPublication.PartPage.bounded(afterPart, plan.partCount(), parts);
        }
    }

    private static void requireOne(int changed) {
        if (changed != 1) throw JdbcStageImportStore.denied();
    }
}
