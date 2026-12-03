package org.pangrova.persistence.file.postgresql.importing;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.UUID;

import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.blob.ManagedBlobStorage;
import org.pangrova.persistence.file.api.importing.StageImportStore;

/** Exact original managed multipart custody rows, independent of provider I/O or publication. */
final class JdbcStageMultipartEvidence {
    private JdbcStageMultipartEvidence() {}

    record MultipartRow(String originNonce, String disposition, String authoredVersion,
                                String resolvedTask) {}

    static MultipartRow requireRow(Connection connection, StageImportAccess.Request request,
            ManagedBlobStorage.MultipartHandle handle) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT origin_nonce_sha256,disposition,authored_version,resolved_task_id
                FROM managed_blob_multipart_transfers
                WHERE backend_sha256=? AND provider_upload_id=? AND blob_tenant_scope=? AND content_sha256=?
                    AND content_bytes=? AND owner_kind=? AND owner_id=? AND source_sha256=?
                    AND origin_execution_id=? FOR UPDATE
                """)) {
            query.setString(1, handle.backendSha256());
            query.setString(2, handle.uploadId());
            query.setString(3, handle.object().tenantScope());
            query.setString(4, handle.object().checksum());
            query.setLong(5, handle.object().size());
            query.setString(6, JdbcStageImportStore.HOLD_KIND);
            query.setString(7, request.importId().toString());
            query.setString(8, request.sourceSha256());
            query.setString(9, request.attempt().executionId());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw JdbcStageImportStore.denied();
                return new MultipartRow(rows.getString(1), rows.getString(2), rows.getString(3), rows.getString(4));
            }
        }
    }

    static void requireObject(StageImportStore.State state, String source,
            ManagedBlobStorage.MultipartHandle handle) {
        var receipt = JdbcStageCopyEvidence.prepared(state, source).orElseThrow(JdbcStageImportStore::denied);
        if (!receipt.object().equals(handle.object()) || !receipt.backendSha256().equals(handle.backendSha256())) {
            throw JdbcStageImportStore.denied();
        }
    }

    static java.util.List<StageImportStore.PendingMultipart> pending(Connection connection, UUID id)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT source_sha256,backend_sha256,provider_upload_id,blob_tenant_scope,content_sha256,content_bytes
                FROM managed_blob_multipart_transfers WHERE owner_kind=? AND owner_id=? AND disposition IS NULL
                ORDER BY source_sha256
                """)) {
            query.setString(1, JdbcStageImportStore.HOLD_KIND);
            query.setString(2, id.toString());
            var pending = new ArrayList<StageImportStore.PendingMultipart>();
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    var handle = new ManagedBlobStorage.MultipartHandle(
                            new BlobObjectId(rows.getString(4), rows.getString(5), rows.getLong(6)),
                            rows.getString(2), rows.getString(3));
                    pending.add(new StageImportStore.PendingMultipart(rows.getString(1), handle));
                }
            }
            return java.util.List.copyOf(pending);
        }
    }

}
