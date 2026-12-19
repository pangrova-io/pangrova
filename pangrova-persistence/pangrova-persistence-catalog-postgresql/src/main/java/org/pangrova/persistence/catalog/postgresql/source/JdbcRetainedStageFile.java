package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;

/** Resolves the immutable Stage object under the caller's live accepted-snapshot transaction. */
final class JdbcRetainedStageFile {
    private JdbcRetainedStageFile() {}

    static ExactObjectRevision requireOriginal(Connection connection, StageFileSnapshotAuthority.Selection row)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT DISTINCT r.provider,r.scope_sha256,r.object_key,r.version_id,r.content_bytes
                FROM stage_published_exact_file_references r
                JOIN stage_import_jobs j USING(import_id)
                JOIN stage_import_write_bindings b USING(import_id)
                JOIN stage_import_copy_receipts c ON c.import_id=r.import_id AND c.tenant_id=r.tenant_id
                    AND c.source_sha256=r.source_sha256 AND c.content_sha256=r.content_sha256
                    AND c.content_bytes=r.content_bytes
                WHERE r.tenant_id=? AND r.fingerprint=? AND r.snapshot_version=? AND r.snapshot_manifest_sha256=?
                    AND r.publication_id=? AND r.content_sha256=? AND r.content_bytes=? AND c.mime_type=?
                    AND c.blob_tenant_scope=? AND j.tenant_id=r.tenant_id AND j.terminal='PUBLISHED'
                    AND b.publication_mode='EXACT_VERSIONED' AND b.binding_json->>'fileColumn'=?
                    AND EXISTS (
                        SELECT 1 FROM jsonb_array_elements(b.exact_row_locators) AS locators(locator)
                        WHERE locator->>'sourceSha256'=r.source_sha256
                          AND encode(sha256(convert_to(locator->>'uri','UTF8')),'hex')=?
                    )
                LIMIT 2
                """)) {
            var snapshot = row.snapshot();
            int argument = 1;
            statement.setString(argument++, row.key().tenant());
            statement.setString(argument++, snapshot.membershipId());
            statement.setLong(argument++, snapshot.version());
            statement.setString(argument++, HexFormat.of().formatHex(snapshot.manifestSha256()));
            statement.setObject(argument++, row.publicationId());
            statement.setString(argument++, row.contentSha256());
            statement.setLong(argument++, row.bytes());
            statement.setString(argument++, row.mimeType());
            statement.setString(argument++, Sha256Digests.sha256Hex(row.key().tenant()));
            statement.setString(argument++, row.field());
            statement.setString(argument, row.locatorSha256());
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new IllegalStateException("Held snapshot has no matching Stage FILE root");
                var revision = ExactObjectRevision.restore(result.getString(1), result.getString(2),
                        result.getString(3), result.getString(4), result.getLong(5)).orElseThrow();
                if (result.next()) throw new IllegalStateException("Held Stage FILE resolves to multiple revisions");
                return revision;
            }
        }
    }
}
