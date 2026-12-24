package org.pangrova.persistence.file.postgresql.importing;

import org.pangrova.file.api.importing.enums.StageTransferKind;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.security.api.exception.AccessDeniedException;

/** Durable append-only physical publication facts; the caller owns the existing Stage transaction and nonce fence. */
final class JdbcStageExactPublicationRows {
    private static final String JOINED_SOURCES = """
            SELECT DISTINCT a.source_sha256,j.selected_publication_id,r.provider,r.scope_sha256,
                r.object_key,ack.version_id,r.content_bytes
            FROM stage_import_copy_admissions a
            JOIN stage_import_exact_joined_selections j ON j.nonce_sha256=a.nonce_sha256
                AND j.closed_result_sha256=a.closed_result_sha256
            JOIN stage_import_exact_publication_reservations r ON r.publication_id=j.selected_publication_id
            JOIN stage_import_exact_publication_acks ack ON ack.publication_id=r.publication_id
            WHERE a.import_id=? AND a.execution_id=? AND a.manifest_sha256=?
                AND a.closed_kind='RESULT' AND a.closed_succeeded AND a.redeemed
                AND a.closed_result_sha256=encode(sha256(a.closed_result_bytes),'hex')
                AND stage_exact_joined_selection_matches(j.nonce_sha256,j.candidate_publication_id,
                    j.selected_publication_id)
            """;
    private static final String ALL_JOINED_SOURCES = JOINED_SOURCES + " LIMIT ?";
    private static final String PAGE_JOINED_SOURCES = JOINED_SOURCES + " AND a.source_sha256=ANY(?) LIMIT ?";

    private JdbcStageExactPublicationRows() {}

    /** Also works against a pre-V200 schema during legacy upgrade and existing receipt replay. */
    static boolean exactCohort(Connection connection, UUID importId, String sourceSha256) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT COALESCE(to_jsonb(r)->>'exact_publication_cohort','false')::boolean
                FROM stage_import_copy_receipts r WHERE import_id=? AND source_sha256=?
                """)) {
            query.setObject(1, importId);
            query.setString(2, sourceSha256);
            try (var rows = query.executeQuery()) {
                return rows.next() && rows.getBoolean(1);
            }
        }
    }

    static void reserve(Connection connection, StageImportManifest manifest, String nonceHash,
            StageExactPublication.Reservation reservation, boolean retainLate) throws SQLException {
        var target = reservation.target();
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(connection, java.util.List.of(
                new PackRegistration(target.provider().name(), target.objectKey(), null)));
        // A lost reservation response is not permission to reuse the physical target. One nonce, one attempt.
        String sql = retainLate ? """
                INSERT INTO stage_import_exact_publication_reservations(
                    publication_id,import_id,source_sha256,tenant_id,blob_tenant_scope,content_sha256,
                    content_bytes,backend_sha256,origin_nonce_sha256,provider,scope_sha256,object_key,
                    late_receipt_cohort)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,TRUE) ON CONFLICT(origin_nonce_sha256) DO NOTHING
                """ : """
                INSERT INTO stage_import_exact_publication_reservations(
                    publication_id,import_id,source_sha256,tenant_id,blob_tenant_scope,content_sha256,
                    content_bytes,backend_sha256,origin_nonce_sha256,provider,scope_sha256,object_key)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(origin_nonce_sha256) DO NOTHING
                """;
        try (var insert = connection.prepareStatement(sql)) {
            bindReservation(insert, manifest, nonceHash, reservation);
            if (insert.executeUpdate() != 1) throw denied();
        }
    }

    static int bindReservation(java.sql.PreparedStatement insert, StageImportManifest manifest, String nonceHash,
            StageExactPublication.Reservation reservation) throws SQLException {
        var receipt = reservation.content();
        var target = reservation.target();
        int column = 1;
        insert.setObject(column++, reservation.publicationId());
        insert.setObject(column++, manifest.importId());
        insert.setString(column++, receipt.sourceSha256());
        insert.setString(column++, manifest.tenantId());
        insert.setString(column++, receipt.object().tenantScope());
        insert.setString(column++, receipt.object().checksum());
        insert.setLong(column++, receipt.object().size());
        insert.setString(column++, receipt.backendSha256());
        insert.setString(column++, nonceHash);
        insert.setString(column++, target.provider().name());
        insert.setString(column++, target.scopeSha256());
        insert.setString(column++, target.objectKey());
        return column;
    }

    static void requireReservation(Connection connection, StageImportManifest manifest, String nonceHash,
            StageExactPublication.Reservation reservation) throws SQLException {
        var receipt = reservation.content();
        var target = reservation.target();
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_exact_publication_reservations
                WHERE publication_id=? AND import_id=? AND source_sha256=? AND tenant_id=?
                  AND blob_tenant_scope=? AND content_sha256=? AND content_bytes=? AND backend_sha256=?
                  AND origin_nonce_sha256=? AND provider=? AND scope_sha256=? AND object_key=?
                """)) {
            int column = 1;
            query.setObject(column++, reservation.publicationId());
            query.setObject(column++, manifest.importId());
            query.setString(column++, receipt.sourceSha256());
            query.setString(column++, manifest.tenantId());
            query.setString(column++, receipt.object().tenantScope());
            query.setString(column++, receipt.object().checksum());
            query.setLong(column++, receipt.object().size());
            query.setString(column++, receipt.backendSha256());
            query.setString(column++, nonceHash);
            query.setString(column++, target.provider().name());
            query.setString(column++, target.scopeSha256());
            query.setString(column++, target.objectKey());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw denied();
            }
        }
    }

    static void acknowledge(Connection connection, StageExactPublication.OriginalAcknowledgement acknowledgement)
            throws SQLException {
        acknowledge(connection, acknowledgement.reservation(), acknowledgement.revision());
    }

    static void acknowledge(Connection connection, StageExactPublication.Reservation reservation,
            ExactObjectRevision revision) throws SQLException {
        requireExactRevision(reservation, revision);
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(connection, List.of(new PackRegistration(
                revision.provider().name(), revision.objectKey(), revision.versionId())));
        var id = reservation.publicationId();
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_exact_publication_acks(publication_id,version_id)
                VALUES(?,?) ON CONFLICT(publication_id) DO NOTHING
                """)) {
            insert.setObject(1, id);
            insert.setString(2, revision.versionId());
            insert.executeUpdate();
        }
        requireAcknowledgement(connection, reservation, revision);
    }

    private static void requireExactRevision(StageExactPublication.Reservation reservation,
            ExactObjectRevision revision) {
        if (!reservation.target().acknowledged(revision.versionId()).equals(revision)) throw denied();
    }

    private static void requireAcknowledgement(Connection connection,
            StageExactPublication.Reservation reservation, ExactObjectRevision revision) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT version_id FROM stage_import_exact_publication_acks WHERE publication_id=?
                """)) {
            query.setObject(1, reservation.publicationId());
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !revision.versionId().equals(rows.getString(1))) throw denied();
            }
        }
    }

    static StageExactPublication.Selection select(Connection connection, StageImportManifest manifest,
            StageExactPublication.VerifiedReadback verified) throws SQLException {
        var ack = verified.acknowledged();
        return select(connection, manifest, ack.reservation(), ack.revision(), verified.sha256());
    }

    static StageExactPublication.Selection select(Connection connection, StageImportManifest manifest,
            StageExactPublication.Reservation reservation, ExactObjectRevision revision, String verifiedSha256)
            throws SQLException {
        requireExactRevision(reservation, revision);
        var receipt = reservation.content();
        if (!Sha256Digests.equalSha256(receipt.object().checksum(), verifiedSha256)) throw denied();
        requireAcknowledgement(connection, reservation, revision);
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_exact_publication_verifications(publication_id,content_sha256)
                VALUES(?,?) ON CONFLICT(publication_id) DO NOTHING
                """)) {
            insert.setObject(1, reservation.publicationId());
            insert.setString(2, verifiedSha256);
            insert.executeUpdate();
        }
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_exact_publication_verifications
                WHERE publication_id=? AND content_sha256=?
                """)) {
            query.setObject(1, reservation.publicationId());
            query.setString(2, verifiedSha256);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw denied();
            }
        }
        try (var insert = connection.prepareStatement("""
                INSERT INTO managed_file_exact_publication_selection(tenant_id,blob_tenant_scope,content_sha256,
                    content_bytes,backend_sha256,publication_id)
                VALUES(?,?,?,?,?,?) ON CONFLICT(tenant_id,blob_tenant_scope,content_sha256,content_bytes,backend_sha256)
                DO NOTHING
                """)) {
            bindContent(insert, manifest, reservation);
            insert.setObject(6, reservation.publicationId());
            insert.executeUpdate();
        }
        return selected(connection, manifest, reservation);
    }

    record JoinedCandidate(UUID candidatePublicationId, StageExactPublication.Selection selected) {}

    /** Re-observe the exact current candidate's original ACK/readback and its durable retained CAS winner. */
    static Optional<JoinedCandidate> selectedForAttempt(Connection connection,
            StageImportManifest manifest, String nonce, StageImportManifest.CopyReceipt receipt,
            StageImportAccess.OriginalIssuance issued) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT r.publication_id,r.provider,r.scope_sha256,r.object_key,r.content_bytes,r.transfer_kind
                FROM stage_import_exact_publication_reservations r
                JOIN stage_import_exact_publication_acks a USING(publication_id)
                JOIN stage_import_exact_publication_verifications v USING(publication_id)
                WHERE r.import_id=? AND r.source_sha256=? AND r.tenant_id=? AND r.blob_tenant_scope=?
                    AND r.content_sha256=? AND r.content_bytes=? AND r.backend_sha256=?
                    AND v.content_sha256=r.content_sha256
                    AND ((r.transfer_kind='SINGLE' AND r.origin_nonce_sha256=?)
                       OR (r.transfer_kind='MULTIPART' AND stage_exact_multipart_head(r.publication_id)=?))
                    AND NOT EXISTS(SELECT 1 FROM stage_import_copy_root_retirements t WHERE t.import_id=r.import_id)
                """)) {
            query.setObject(1, manifest.importId());
            query.setString(2, receipt.sourceSha256());
            query.setString(3, manifest.tenantId());
            query.setString(4, receipt.object().tenantScope());
            query.setString(5, receipt.object().checksum());
            query.setLong(6, receipt.object().size());
            query.setString(7, receipt.backendSha256());
            query.setString(8, nonce);
            query.setString(9, nonce);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                UUID id = rows.getObject(1, UUID.class);
                var target = new ExactObjectRevision.Target(StorageType.valueOf(rows.getString(2)),
                        rows.getString(3), rows.getString(4), rows.getLong(5));
                var reservation = new StageExactPublication.Reservation(id, receipt,
                        StageExactPublication.publicationPath(id, receipt), target,
                        StageTransferKind.valueOf(rows.getString(6)));
                if (rows.next()) throw denied();
                JdbcStageOriginalReceipts.requireActive(connection, reservation, nonce, issued);
                return Optional.of(new JoinedCandidate(id, selected(connection, manifest, reservation)));
            }
        }
    }

    /** Closes the exact positive witness in the same transaction as the validated canonical Worker result. */
    static void join(Connection connection, String nonce, JoinedCandidate candidate, String resultSha256)
            throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO stage_import_exact_joined_selections
                    (nonce_sha256,candidate_publication_id,selected_publication_id,closed_result_sha256)
                VALUES(?,?,?,?)
                """)) {
            insert.setString(1, nonce);
            insert.setObject(2, candidate.candidatePublicationId());
            insert.setObject(3, candidate.selected().publicationId());
            insert.setString(4, resultSha256);
            if (insert.executeUpdate() != 1) throw denied();
        }
    }

    /** Reads the exact immutable V214 task close, never substitutes an unjoined current selection. */
    static void requireJoined(Connection connection, String nonce, JoinedCandidate candidate, String digest)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_exact_joined_selections
                WHERE nonce_sha256=? AND candidate_publication_id=? AND selected_publication_id=?
                    AND closed_result_sha256=?
                    AND stage_exact_joined_selection_matches(nonce_sha256,candidate_publication_id,
                        selected_publication_id)
                """)) {
            query.setString(1, nonce);
            query.setObject(2, candidate.candidatePublicationId());
            query.setObject(3, candidate.selected().publicationId());
            query.setString(4, digest);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw denied();
            }
        }
    }

    /**
     * All-source private emission proof. V214's exact positive relation and original closed-result
     * digest are mandatory. Identical successful retries collapse only by immutable selected identity;
     * differently selected revisions or incomplete manifest coverage are not a row plan.
     */
    static List<StageImportManifest.JoinedExactCopy> joinedFiles(Connection connection,
            StageImportStore.State state, boolean complete) throws SQLException {
        var manifest = state.manifest();
        requireJoinedObservationDrain(connection, manifest);
        var joined = joinedSelections(connection, manifest, state.prepared(), null);
        var result = new ArrayList<StageImportManifest.JoinedExactCopy>();
        for (var source : manifest.sources()) {
            var copy = joined.get(source.sha256());
            if (copy == null) {
                if (complete) throw denied();
                continue;
            }
            result.add(copy);
        }
        if (joined.size() != result.size()) throw denied();
        return List.copyOf(result);
    }

    static java.util.Map<String, StageImportManifest.JoinedExactCopy> joinedSelections(Connection connection,
            StageImportManifest manifest, List<StageImportManifest.CopyReceipt> receipts, List<String> page)
            throws SQLException {
        var prepared = new HashMap<String, StageImportManifest.CopyReceipt>();
        for (var receipt : receipts) {
            manifest.requireReceipt(receipt);
            if (prepared.putIfAbsent(receipt.sourceSha256(), receipt) != null) throw denied();
        }
        var joined = new HashMap<String, StageImportManifest.JoinedExactCopy>();
        // The live client observes only already joined sources in its page. It cannot grant a reader lease.
        try (var filter = new JdbcStageCopyEvidence.SourceSelection(connection, page);
                var query = page == null ? connection.prepareStatement(ALL_JOINED_SOURCES)
                        : connection.prepareStatement(PAGE_JOINED_SOURCES)) {
            query.setObject(1, manifest.importId());
            query.setString(2, manifest.executionId());
            query.setString(3, manifest.sha256());
            filter.bind(query, 4);
            int count = page == null ? manifest.sources().size() : page.size();
            query.setInt(page == null ? 4 : 5, count + 1);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    String source = rows.getString(1);
                    var receipt = prepared.get(source);
                    if (receipt == null) throw denied();
                    var revision = new ExactObjectRevision(StorageType.valueOf(rows.getString(3)), rows.getString(4),
                            rows.getString(5), rows.getString(6), rows.getLong(7));
                    var selected = new ManagedFileRevision(rows.getObject(2, UUID.class), receipt.object(),
                            receipt.mimeType(), revision);
                    if (joined.putIfAbsent(source, new StageImportManifest.JoinedExactCopy(receipt, selected))
                            != null) throw denied();
                }
            }
        }
        return joined;
    }

    private static void requireJoinedObservationDrain(Connection connection, StageImportManifest manifest)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM stage_import_copy_admissions WHERE import_id=? AND closed_result_sha256 IS NULL
                LIMIT 1
                """)) {
            query.setObject(1, manifest.importId());
            try (var rows = query.executeQuery()) {
                if (rows.next()) throw denied();
            }
        }
    }

    // The original prepared root is permanent under V187 and excluded from retirement by V200.
    // Retain that positive witness explicitly; this private selection is not a future GC reader lease.
    private static StageExactPublication.Selection selected(Connection connection, StageImportManifest manifest,
            StageExactPublication.Reservation reservation) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT s.publication_id,r.provider,r.scope_sha256,r.object_key,a.version_id,r.content_bytes
                FROM managed_file_exact_publication_selection s
                JOIN stage_import_exact_publication_reservations r ON r.publication_id=s.publication_id
                JOIN stage_import_exact_publication_acks a ON a.publication_id=r.publication_id
                JOIN stage_import_exact_publication_verifications v ON v.publication_id=r.publication_id
                    AND v.content_sha256=s.content_sha256
                JOIN stage_import_copy_receipts p ON p.import_id=r.import_id AND p.source_sha256=r.source_sha256
                    AND p.tenant_id=s.tenant_id AND p.blob_tenant_scope=s.blob_tenant_scope
                    AND p.content_sha256=s.content_sha256 AND p.content_bytes=s.content_bytes
                    AND p.backend_sha256=s.backend_sha256 AND p.exact_publication_cohort
                WHERE s.tenant_id=? AND s.blob_tenant_scope=? AND s.content_sha256=?
                    AND s.content_bytes=? AND s.backend_sha256=?
                    AND NOT EXISTS(SELECT 1 FROM stage_import_copy_root_retirements t WHERE t.import_id=r.import_id)
                """)) {
            bindContent(query, manifest, reservation);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw denied();
                var revision = new ExactObjectRevision(StorageType.valueOf(rows.getString(2)), rows.getString(3),
                        rows.getString(4), rows.getString(5), rows.getLong(6));
                return new StageExactPublication.Selection(rows.getObject(1, UUID.class),
                        reservation.content().object(), reservation.content().backendSha256(), revision);
            }
        }
    }

    private static void bindContent(java.sql.PreparedStatement statement, StageImportManifest manifest,
            StageExactPublication.Reservation reservation) throws SQLException {
        var receipt = reservation.content();
        statement.setString(1, manifest.tenantId());
        statement.setString(2, receipt.object().tenantScope());
        statement.setString(3, receipt.object().checksum());
        statement.setLong(4, receipt.object().size());
        statement.setString(5, receipt.backendSha256());
    }

    private static AccessDeniedException denied() {
        return new AccessDeniedException("Stage exact publication lacks its original durable reservation or ACK");
    }
}
