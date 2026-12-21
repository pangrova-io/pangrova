package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.OriginalRetainedFile;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.UUID;

/** Resolves the immutable Stage object under the caller's live accepted-snapshot transaction. */
final class JdbcRetainedStageFile {
    private JdbcRetainedStageFile() {}

    static ExactObjectRevision requireOriginal(Connection connection, StageFileSnapshotAuthority.Selection row)
            throws SQLException {
        return requireOriginal(connection, row.snapshot(), row.publicationId(), row.contentSha256(), row.bytes(),
                row.mimeType(), row.field(), row.locatorSha256());
    }

    /** Resolve only a signed locator from the requested FILE field in this exact accepted Stage snapshot. */
    static OriginalRetainedFile resolve(Connection connection, StageFileSnapshotAuthority.Publication publication,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog, String destination) throws SQLException {
        var source = publication.snapshot();
        try (var statement = connection.prepareStatement("""
                SELECT DISTINCT locator->>'uri',r.content_sha256,r.content_bytes,c.mime_type
                FROM stage_published_exact_file_references r
                JOIN stage_import_write_bindings b USING(import_id)
                JOIN stage_import_copy_receipts c ON c.import_id=r.import_id AND c.tenant_id=r.tenant_id
                    AND c.source_sha256=r.source_sha256 AND c.content_sha256=r.content_sha256
                    AND c.content_bytes=r.content_bytes
                CROSS JOIN LATERAL jsonb_array_elements(b.exact_row_locators) AS locators(locator)
                WHERE r.tenant_id=? AND r.fingerprint=? AND r.snapshot_version=? AND r.snapshot_manifest_sha256=?
                    AND r.publication_id=? AND b.binding_json->>'fileColumn'=? AND b.publication_mode='EXACT_VERSIONED'
                    AND locator->>'sourceSha256'=r.source_sha256 AND r.provider='S3'
                    AND c.blob_tenant_scope=? AND r.content_bytes BETWEEN 1 AND ?
                LIMIT 2
                """)) {
            statement.setString(1, source.tenant());
            statement.setString(2, source.membershipId());
            statement.setLong(3, source.version());
            statement.setString(4, HexFormat.of().formatHex(source.manifestSha256()));
            statement.setObject(5, publication.publicationId());
            statement.setString(6, publication.field());
            statement.setString(7, Sha256Digests.sha256Hex(source.tenant()));
            statement.setLong(8, OriginalRetainedFile.MAX_BYTES);
            String locator;
            StageFileSnapshotAuthority.Selection row;
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new IllegalArgumentException("No matching original managed FILE");
                locator = result.getString(1);
                row = new StageFileSnapshotAuthority.Selection(publication.key(), source, publication.owner(),
                        publication.field(), publication.publicationId(), Sha256Digests.sha256Hex(locator),
                        result.getString(2), result.getLong(3), result.getString(4));
                if (result.next()) throw new IllegalStateException("Ambiguous original managed FILE publication");
            }
            return OriginalRetainedFile.freeze(row, catalog, requireOriginal(connection, row), locator, destination);
        }
    }

    /** Join the same physical task to its admitted publication and still-held FILE before candidate publication. */
    static void requireIssued(Connection connection, OriginalRetainedFile file, UUID event) throws SQLException {
        var snapshot = file.snapshot();
        try (var statement = connection.prepareStatement("""
                SELECT 1 FROM managed_source_task_read_roots r
                JOIN managed_source_publications p ON p.fingerprint=r.fingerprint
                JOIN managed_source_retained_snapshot_pins h
                  ON (p.catalog_name,p.catalog_incarnation,p.tenant_id,p.table_id,p.published_version,p.fingerprint)
                   = (h.catalog_name,h.catalog_incarnation,h.tenant_id,h.table_id,h.published_version,h.fingerprint)
                WHERE r.issuance_event_id=? AND r.execution_id=? AND r.source_format='LANCE' AND r.fingerprint=?
                  AND r.execution_drained_at IS NULL
                  AND p.catalog_name=? AND p.catalog_incarnation=? AND p.catalog_revision=? AND p.tenant_id=?
                  AND p.schema_name=? AND p.table_name=? AND p.table_id=? AND p.generation=? AND p.dataset_uri=?
                  AND p.published_version=? AND p.exact_revision_scope_sha256=? AND p.state='ACCEPTED'
                  AND p.manifest_relative_path=? AND p.manifest_sha256=? AND p.schema_sha256=?
                  AND p.manifest_size=? AND p.naming_scheme=?
                  AND h.owner_namespace=? AND h.owner_generation=0 AND h.owner_attempt=h.fingerprint
                  AND h.released_at IS NULL
                FOR SHARE OF p,h
                """)) {
            int index = 1;
            statement.setObject(index++, event);
            statement.setString(index++, file.executionId());
            statement.setString(index++, snapshot.membershipId());
            statement.setString(index++, file.source().catalog());
            statement.setString(index++, snapshot.deployment().incarnation());
            statement.setLong(index++, snapshot.acceptedOriginRevision());
            statement.setString(index++, snapshot.tenant());
            statement.setString(index++, file.source().schema());
            statement.setString(index++, file.source().table());
            statement.setString(index++, snapshot.tableId());
            statement.setLong(index++, snapshot.generation());
            statement.setString(index++, snapshot.datasetUri());
            statement.setLong(index++, snapshot.version());
            statement.setString(index++, snapshot.exactRevisionScopeSha256());
            statement.setString(index++, snapshot.manifestRelativePath());
            statement.setBytes(index++, snapshot.manifestSha256());
            statement.setBytes(index++, snapshot.schemaSha256());
            statement.setLong(index++, snapshot.manifestSize());
            statement.setString(index++, snapshot.namingScheme());
            statement.setString(index, file.holdId());
            try (var result = statement.executeQuery()) {
                if (!result.next() || result.next()) {
                    throw new IllegalStateException("Retained FILE is missing its original held task root");
                }
            }
        }
        var original = requireOriginal(connection, snapshot, file.publicationId(), file.contentSha256(),
                file.revision().sizeBytes(), file.mimeType(), file.column(), file.locatorSha256());
        if (!original.equals(file.revision())) {
            throw new IllegalStateException("Retained FILE differs from its original published revision");
        }
    }

    private static ExactObjectRevision requireOriginal(Connection connection, AcceptedSourceSnapshot snapshot,
            UUID publicationId, String contentSha256, long bytes, String mimeType, String field, String locatorSha256)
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
            int argument = 1;
            statement.setString(argument++, snapshot.tenant());
            statement.setString(argument++, snapshot.membershipId());
            statement.setLong(argument++, snapshot.version());
            statement.setString(argument++, HexFormat.of().formatHex(snapshot.manifestSha256()));
            statement.setObject(argument++, publicationId);
            statement.setString(argument++, contentSha256);
            statement.setLong(argument++, bytes);
            statement.setString(argument++, mimeType);
            statement.setString(argument++, Sha256Digests.sha256Hex(snapshot.tenant()));
            statement.setString(argument++, field);
            statement.setString(argument, locatorSha256);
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
