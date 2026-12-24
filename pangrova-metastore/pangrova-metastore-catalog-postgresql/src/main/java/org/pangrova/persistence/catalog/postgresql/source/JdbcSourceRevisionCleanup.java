package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCleanupAbsenceProof;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.security.MessageDigest;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Only sealed original winner receipts may enter the version-specific shared filesystem reclaim route. */
final class JdbcSourceRevisionCleanup {
    private static final String RECEIPT_COLUMNS = "relative_path,size_bytes,purpose,s3_version_id,"
            + "exact_revision_provider,exact_revision_scope_sha256,exact_revision_key,exact_revision_version,"
            + "winner_write_sha256";

    // ABORTED is only the durable admission barrier, not evidence that an issued sibling
    // preparation has physically exited. Keep the existing overlapping-path veto until drain.
    private static final String LIVE_SIBLING = """
            SELECT 1 FROM managed_source_objects other JOIN managed_source_publications p
                ON p.fingerprint=other.fingerprint
            CROSS JOIN (VALUES (CAST(? AS text),CAST(? AS text))) AS reserved(dataset_uri,bucket_prefix)
            WHERE p.fingerprint<>o.fingerprint AND other.deleted_at IS NULL
                AND (p.state<>'ABORTED' OR EXISTS (
                    SELECT 1 FROM managed_source_prepare_invocations invocation
                    WHERE invocation.fingerprint=p.fingerprint AND invocation.state<>'DRAINED'
                ))
                AND (
                    (other.relative_path=o.relative_path AND p.dataset_uri=reserved.dataset_uri)
                    OR (starts_with(p.dataset_uri,reserved.bucket_prefix)
                        AND starts_with(reserved.bucket_prefix||o.exact_revision_key,
                            rtrim(p.dataset_uri,'/')||'/')
                        AND other.relative_path=substring(reserved.bucket_prefix||o.exact_revision_key
                            FROM char_length(rtrim(p.dataset_uri,'/'))+2))
                )
            """;

    private JdbcSourceRevisionCleanup() {}

    private static void lockExactVersions(Connection connection, List<ExactObjectRevision> revisions)
            throws SQLException {
        JdbcObjectVersionCustodyFence.lock(connection, revisions.stream().map(revision ->
                new JdbcObjectVersionCustodyFence.ObjectVersion(
                        revision.provider().name(), revision.objectKey(), revision.versionId())).toList(), true);
    }

    static Optional<SourceCleanupBatch> reserve(Connection connection, SourcePublicationReservation reservation)
            throws SQLException {
        JdbcSourceCleanupRegistrationFence.lock(connection, reservation);
        var scope = JdbcSourceCleanupRegistrationFence.scope(reservation);
        var replay = reservedBatch(connection, reservation);
        if (replay.isPresent()) {
            var original = batch(connection, reservation, replay.orElseThrow());
            lockExactVersions(connection, original.exactRevisions());
            // Keep the same immutable cleanup receipt pending if another publisher now holds the path.
            // An existing deletion identifier does not grant permission to bypass the live owner check.
            return hasLiveSibling(connection, reservation, original.cleanupId())
                    || JdbcDatasetMediaCleanupProtection.active(connection, scope, original.exactRevisions())
                    ? Optional.empty() : Optional.of(original);
        }
        var objects = new ArrayList<SourceObjectPage.ObjectReference>();
        var revisions = new ArrayList<ExactObjectRevision>();
        try (var statement = connection.prepareStatement("SELECT " + RECEIPT_COLUMNS
                + " FROM managed_source_objects o WHERE o.fingerprint=? AND o.cleanup_id IS NULL"
                + " AND o.deleted_at IS NULL AND o.purpose='WINNER_SIDECAR' AND o.winner_write_sha256 IS NOT NULL"
                + " AND NOT EXISTS (" + LIVE_SIBLING + ")"
                + " ORDER BY o.relative_path COLLATE \"C\" LIMIT ? FOR UPDATE OF o")) {
            statement.setString(1, reservation.fingerprint());
            statement.setString(2, reservation.base().datasetUri());
            statement.setString(3, scope.bucketPrefix());
            statement.setInt(4, SourceCleanupBatch.MAX_EXACT_OBJECTS);
            try (var result = statement.executeQuery()) {
                readMembers(result, reservation, objects, revisions);
            }
        }
        if (objects.isEmpty()) return Optional.empty();
        requirePageProofs(connection, reservation, objects);
        // The original Stage provider's COMPLIANCE hold still guards in-flight publication.
        // A committed Dataset receipt is an additional veto, not proof that other owners are absent.
        lockExactVersions(connection, revisions);
        if (JdbcDatasetMediaCleanupProtection.active(connection, scope, revisions)) return Optional.empty();
        String id = UUID.randomUUID().toString().replace("-", "");
        var batch = newBatch(reservation, id, objects, revisions);
        try (var statement = connection.prepareStatement("INSERT INTO managed_source_cleanup_batches("
                + "cleanup_id,fingerprint,objects_sha256,object_count,state,reserved_at,exact_receipt_sha256)"
                + " VALUES(?,?,?,?,'DELETING',clock_timestamp(),?)")) {
            statement.setString(1, id);
            statement.setString(2, reservation.fingerprint());
            statement.setBytes(3, batch.sha256());
            statement.setInt(4, objects.size());
            statement.setString(5, batch.exactReceiptSha256());
            statement.executeUpdate();
        }
        try (var statement = connection.prepareStatement("UPDATE managed_source_objects SET cleanup_id=?"
                + " WHERE fingerprint=? AND relative_path=? AND cleanup_id IS NULL AND deleted_at IS NULL")) {
            for (var object : objects) {
                statement.setString(1, id);
                statement.setString(2, reservation.fingerprint());
                statement.setString(3, object.relativePath());
                if (statement.executeUpdate() != 1) {
                    throw new IllegalStateException("Typed cleanup lost its exact source reservation");
                }
            }
        }
        return Optional.of(batch);
    }

    private static Optional<String> reservedBatch(Connection connection, SourcePublicationReservation reservation)
            throws SQLException {
        try (var query = connection.prepareStatement("SELECT cleanup_id FROM managed_source_cleanup_batches "
                + "WHERE fingerprint=? AND state='DELETING' ORDER BY cleanup_id LIMIT 1 FOR UPDATE")) {
            query.setString(1, reservation.fingerprint());
            try (var result = query.executeQuery()) {
                return result.next() ? Optional.of(result.getString(1)) : Optional.empty();
            }
        }
    }

    private static boolean hasLiveSibling(Connection connection, SourcePublicationReservation reservation,
            String cleanupId) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM managed_source_objects o
                WHERE o.fingerprint=? AND o.cleanup_id=? AND EXISTS (
                """ + LIVE_SIBLING + ") LIMIT 1")) {
            query.setString(1, reservation.fingerprint());
            query.setString(2, cleanupId);
            query.setString(3, reservation.base().datasetUri());
            query.setString(4, JdbcSourceCleanupRegistrationFence.scope(reservation).bucketPrefix());
            try (var result = query.executeQuery()) {
                return result.next();
            }
        }
    }

    static void complete(Connection connection, SourcePublicationReservation reservation, SourceCleanupBatch expected,
            Optional<SourceCleanupAbsenceProof> proof) throws SQLException {
        var actual = batch(connection, reservation, expected.cleanupId());
        if (!actual.executionId().equals(expected.executionId()) || !actual.fingerprint().equals(expected.fingerprint())
                || !actual.datasetUri().equals(expected.datasetUri()) || !actual.objects().equals(expected.objects())
                || !MessageDigest.isEqual(actual.sha256(), expected.sha256())
                || !actual.exactRevisionScopeSha256().equals(expected.exactRevisionScopeSha256())
                || !actual.exactRevisions().equals(expected.exactRevisions())
                || !Sha256Digests.equalSha256(actual.exactReceiptSha256(), expected.exactReceiptSha256())) {
            throw new IllegalArgumentException(
                    "Typed cleanup acknowledgement differs from its original winner receipt");
        }
        JdbcSourceAbsenceProofs.retain(connection, actual, proof.orElseThrow(() ->
                new IllegalArgumentException("Typed cleanup requires joined provider absence observations")));
        JdbcSourceObjectCleanup.markDeleted(connection, reservation, expected);
    }

    private static SourceCleanupBatch batch(Connection connection, SourcePublicationReservation reservation,
            String id) throws SQLException {
        byte[] digest;
        int count;
        String typedDigest;
        try (var statement = connection.prepareStatement("SELECT objects_sha256,object_count,exact_receipt_sha256"
                + " FROM managed_source_cleanup_batches WHERE cleanup_id=? AND fingerprint=? FOR UPDATE")) {
            statement.setString(1, id);
            statement.setString(2, reservation.fingerprint());
            try (var result = statement.executeQuery()) {
                if (!result.next() || result.getString(3) == null) {
                    throw new IllegalStateException("Typed source cleanup cannot adopt a legacy reservation");
                }
                digest = result.getBytes(1);
                count = result.getInt(2);
                typedDigest = result.getString(3);
            }
        }
        var objects = new ArrayList<SourceObjectPage.ObjectReference>();
        var revisions = new ArrayList<ExactObjectRevision>();
        try (var statement = connection.prepareStatement("SELECT " + RECEIPT_COLUMNS
                + " FROM managed_source_objects WHERE fingerprint=? AND cleanup_id=?"
                + " ORDER BY relative_path COLLATE \"C\" FOR UPDATE")) {
            statement.setString(1, reservation.fingerprint());
            statement.setString(2, id);
            try (var result = statement.executeQuery()) {
                readMembers(result, reservation, objects, revisions);
            }
        }
        var actual = newBatch(reservation, id, objects, revisions);
        if (objects.size() != count || !MessageDigest.isEqual(actual.sha256(), digest)
                || !Sha256Digests.equalSha256(actual.exactReceiptSha256(), typedDigest)) {
            throw new IllegalStateException("Typed cleanup membership differs from its durable reservation");
        }
        requirePageProofs(connection, reservation, objects);
        return actual;
    }

    private static SourceCleanupBatch newBatch(SourcePublicationReservation reservation, String id,
            List<SourceObjectPage.ObjectReference> objects, List<ExactObjectRevision> revisions) {
        String uri = reservation.base().datasetUri();
        String scope = reservation.exactRevisionScopeSha256();
        String hash = SourceCleanupBatch.exactDigest(reservation.executionId(), reservation.fingerprint(),
                id, uri, scope, objects, revisions);
        return new SourceCleanupBatch(reservation.executionId(), reservation.fingerprint(), id, uri,
                objects, SourceObjectPage.digest(objects), scope, revisions, hash);
    }

    private static void readMembers(ResultSet result, SourcePublicationReservation reservation,
            List<SourceObjectPage.ObjectReference> objects, List<ExactObjectRevision> revisions) throws SQLException {
        while (result.next()) {
            var object = JdbcSourceRevisionReceipts.object(result);
            var revision = JdbcSourceRevisionReceipts.restore(result);
            if (objects.size() >= SourceCleanupBatch.MAX_EXACT_OBJECTS || object.winnerChecksumSha256().isEmpty()
                    || revision.isEmpty() || !revision.equals(JdbcSourceRevisionReceipts.derive(reservation, object))) {
                throw new IllegalStateException("Cleanup object lacks its original typed winning version");
            }
            objects.add(object);
            revisions.add(revision.orElseThrow());
        }
    }

    /** Re-prove each selected receipt's sealed page, at most 16 pages of 512 objects per batch. */
    private static void requirePageProofs(Connection connection, SourcePublicationReservation reservation,
            List<SourceObjectPage.ObjectReference> objects) throws SQLException {
        var verified = new HashSet<Integer>();
        for (var object : objects) {
            try (var statement = connection.prepareStatement("SELECT page_index,after_path,last_path,object_count,"
                    + "page_sha256,is_last,exact_revision_sha256 FROM managed_source_object_pages WHERE fingerprint=?"
                    + " AND after_path COLLATE \"C\" < ? AND last_path COLLATE \"C\" >= ? ORDER BY page_index")) {
                statement.setString(1, reservation.fingerprint());
                statement.setString(2, object.relativePath());
                statement.setString(3, object.relativePath());
                try (var result = statement.executeQuery()) {
                    if (!result.next()) throw new IllegalStateException("Winner has no sealed inventory page");
                    if (verified.add(result.getInt(1))) requirePage(connection, reservation, result);
                    if (result.next()) throw new IllegalStateException("Winner belongs to multiple inventory pages");
                }
            }
        }
    }

    private static void requirePage(Connection connection, SourcePublicationReservation reservation,
            ResultSet receipt) throws SQLException {
        var objects = new ArrayList<SourceObjectPage.ObjectReference>();
        try (var statement = connection.prepareStatement("SELECT " + RECEIPT_COLUMNS
                + " FROM managed_source_objects WHERE fingerprint=? AND relative_path COLLATE \"C\" > ?"
                + " AND relative_path COLLATE \"C\" <= ? ORDER BY relative_path COLLATE \"C\" LIMIT 513")) {
            statement.setString(1, reservation.fingerprint());
            statement.setString(2, receipt.getString("after_path"));
            statement.setString(3, receipt.getString("last_path"));
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    var object = JdbcSourceRevisionReceipts.object(result);
                    if (!JdbcSourceRevisionReceipts.restore(result).equals(
                            JdbcSourceRevisionReceipts.derive(reservation, object))) {
                        throw new IllegalStateException(
                                "Inventory page typed revision differs from its original proof");
                    }
                    objects.add(object);
                }
            }
        }
        var page = new SourceObjectPage(receipt.getInt("page_index"), receipt.getString("after_path"), objects,
                receipt.getBytes("page_sha256"), receipt.getBoolean("is_last"));
        if (objects.size() != receipt.getInt("object_count") || !page.lastPath().equals(receipt.getString("last_path"))
                || !MessageDigest.isEqual(receipt.getBytes("exact_revision_sha256"),
                    JdbcSourceRevisionReceipts.page(reservation, page))) {
            throw new IllegalStateException("Inventory page differs from original winner byte proof");
        }
    }
}
