package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.file.ExactObjectRevision;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/** Existing Dataset media proof pages can veto, but never authorize, a typed source cleanup. */
final class JdbcDatasetMediaCleanupProtection {
    private JdbcDatasetMediaCleanupProtection() {}

    static boolean active(Connection connection, JdbcSourceCleanupRegistrationFence.StoragePrefix scope,
            List<ExactObjectRevision> revisions) throws SQLException {
        return active(connection, scope.provider(), URI.create(scope.bucketPrefix()).getRawAuthority(), revisions);
    }

    static boolean active(Connection connection, String provider, String bucket,
            List<ExactObjectRevision> revisions) throws SQLException {
        if (!hasLiveMediaOwners(connection)) return false;
        var keys = connection.createArrayOf("text", revisions.stream().map(ExactObjectRevision::objectKey).toArray());
        try {
            var versions = connection.createArrayOf("text",
                    revisions.stream().map(ExactObjectRevision::versionId).toArray());
            try (var query = connection.prepareStatement("""
                    SELECT 1 FROM unnest(CAST(? AS text[]),CAST(? AS text[])) AS candidate(object_key,version_id)
                    CROSS JOIN (VALUES (CAST(? AS text),CAST(? AS text))) AS route(provider,bucket)
                    JOIN training_dataset_external_media_pages page ON page.members @> jsonb_build_array(
                        jsonb_build_object('object',jsonb_build_object('provider',route.provider,
                            'objectKey',candidate.object_key,'versionId',candidate.version_id)))
                    JOIN training_dataset_lifecycle owner
                        USING(tenant_id,catalog_name,schema_name,dataset_name,version)
                    CROSS JOIN LATERAL jsonb_array_elements(page.members) AS entry(member)
                    LEFT JOIN storage_profile_revisions original
                        ON original.incarnation_id::text=entry.member->>'profileIncarnation'
                        AND original.revision::text=entry.member->>'profileRevision'
                        AND original.storage_type=route.provider
                    WHERE owner.state IN ('PUBLISHING','PUBLISHED','RETIRING')
                        AND owner.pin_state IN ('PINNED','RELEASING')
                        AND entry.member->'object' @> jsonb_build_object('provider',route.provider,
                            'objectKey',candidate.object_key,'versionId',candidate.version_id)
                        AND (original.bucket=route.bucket OR original.incarnation_id IS NULL)
                    LIMIT 1
                    """)) {
                query.setArray(1, keys);
                query.setArray(2, versions);
                query.setString(3, provider);
                query.setString(4, bucket);
                try (var results = query.executeQuery()) {
                    return results.next();
                }
            } finally {
                versions.free();
            }
        } finally {
            keys.free();
        }
    }

    private static boolean hasLiveMediaOwners(Connection connection) throws SQLException {
        // Do not scan proof pages when no live owner declared external media. A live
        // declaration still requires its original page schema to be usable.
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM training_dataset_lifecycle owner
                JOIN training_dataset_versions definition
                    USING(tenant_id,catalog_name,schema_name,dataset_name,version)
                WHERE owner.state IN ('PUBLISHING','PUBLISHED','RETIRING')
                    AND owner.pin_state IN ('PINNED','RELEASING')
                    AND jsonb_exists(definition.definition_json,'external_media')
                LIMIT 1
                """);
                var results = query.executeQuery()) {
            return results.next();
        }
    }

}
