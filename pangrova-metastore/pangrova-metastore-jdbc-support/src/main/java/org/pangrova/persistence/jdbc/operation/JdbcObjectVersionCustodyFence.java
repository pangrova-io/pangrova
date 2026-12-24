package org.pangrova.persistence.jdbc.operation;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

/** Serializes new snapshot custody and exact retired-object reservations on the original transaction. */
public final class JdbcObjectVersionCustodyFence {
    private static final String SHARED = """
            SELECT pg_advisory_xact_lock_shared(hashtextextended(identity, 1406211451))
            FROM (SELECT DISTINCT identity COLLATE "C"
                    FROM unnest(CAST(? AS text[])) AS versions(identity) ORDER BY 1) AS ordered(identity)
            """;
    private static final String EXCLUSIVE = """
            SELECT pg_advisory_xact_lock(hashtextextended(identity, 1406211451))
            FROM (SELECT DISTINCT identity COLLATE "C"
                    FROM unnest(CAST(? AS text[])) AS versions(identity) ORDER BY 1) AS ordered(identity)
            """;

    private JdbcObjectVersionCustodyFence() {}

    /**
     * Holds exact version identities until commit. Owner checks must use a separate statement after this lock.
     *
     * @param connection original READ COMMITTED transaction
     * @param revisions exact provider versions in this operation
     * @param exclusive true for durable retirement, false for publication custody
     * @throws SQLException if acquisition fails
     */
    public static void lock(Connection connection, List<ObjectVersion> revisions, boolean exclusive)
            throws SQLException {
        if (connection.getAutoCommit()
                || connection.getTransactionIsolation() != Connection.TRANSACTION_READ_COMMITTED) {
            throw new IllegalStateException("Object version custody requires a READ COMMITTED transaction");
        }
        if (revisions.isEmpty()) return;
        // A routing or bucket alias cannot turn a shared physical object into an independent object.
        // Omitting the bucket deliberately permits extra contention; the subsequent owner query checks the route.
        var identities = connection.createArrayOf("text", revisions.stream()
                .map(revision -> "exact-object:" + revision.provider() + ":" + revision.objectKey().length()
                        + ":" + revision.objectKey() + revision.versionId()).toArray());
        try (var query = connection.prepareStatement(exclusive ? EXCLUSIVE : SHARED)) {
            query.setArray(1, identities);
            query.execute();
        } finally {
            identities.free();
        }
    }

    /**
     * Protects new pins against existing or concurrent exact cleanup, including Blob and Native index retirement.
     *
     * @param connection original READ COMMITTED transaction
     * @param pins exact provider versions and their immutable profile authorities
     * @throws SQLException if the lock or retirement query fails
     */
    public static void requireAvailable(Connection connection, List<VersionPin> pins) throws SQLException {
        lock(connection, pins.stream().map(VersionPin::object).toList(), false);
        if (pins.isEmpty()) return;
        // Recheck after waiting: a statement that combines the query and lock can retain a stale snapshot.
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM unnest(CAST(? AS text[]),CAST(? AS text[]),CAST(? AS text[]),
                    CAST(? AS uuid[]),CAST(? AS bigint[]))
                    AS incoming(provider,object_key,version_id,incarnation,revision)
                JOIN LATERAL (
                    SELECT source.dataset_uri FROM managed_source_objects object
                    JOIN managed_source_publications source ON source.fingerprint=object.fingerprint
                    JOIN managed_source_cleanup_batches cleanup
                        ON cleanup.fingerprint=object.fingerprint AND cleanup.cleanup_id=object.cleanup_id
                    WHERE object.exact_revision_provider=incoming.provider
                        AND object.exact_revision_key=incoming.object_key
                        AND object.exact_revision_version=incoming.version_id
                    UNION ALL
                    SELECT source.dataset_uri FROM managed_lance_blob_stage_members object
                    JOIN managed_lance_blob_retention retirement USING(fingerprint)
                    JOIN managed_source_publications source USING(fingerprint)
                    WHERE retirement.retired_at IS NOT NULL AND object.state='VERIFIED'
                        AND (retirement.terminal_state='ABORTED'
                             OR object.role IN ('MANIFEST','TRANSACTION','SEGMENT_MANIFEST'))
                        AND object.provider=incoming.provider
                        AND md5(object.object_key)=md5(incoming.object_key)
                        AND md5(object.version_id)=md5(incoming.version_id)
                        AND object.object_key=incoming.object_key AND object.version_id=incoming.version_id
                    UNION ALL
                    SELECT object.opaque_uri FROM artifact_build_outputs object
                    JOIN artifact_build_jobs original_job USING(tenant_id,job_id)
                    WHERE original_job.state='PUBLISHED' AND original_job.artifact_type IN ('TEXT_INDEX','VECTOR_INDEX')
                        AND (object.native_index_reclaim_reserved_at IS NOT NULL
                             OR object.native_index_reclaimed_at IS NOT NULL)
                        AND object.exact_revision_provider=incoming.provider
                        AND md5(object.exact_revision_key)=md5(incoming.object_key)
                        AND md5(object.exact_revision_version)=md5(incoming.version_id)
                        AND object.exact_revision_key=incoming.object_key
                        AND object.exact_revision_version=incoming.version_id
                    UNION ALL
                    SELECT object.opaque_uri FROM artifact_build_outputs object
                    WHERE (object.training_reclaim_reserved_at IS NOT NULL OR object.training_reclaimed_at IS NOT NULL)
                        AND COALESCE(object.exact_revision_provider,'S3')=incoming.provider
                        AND md5(COALESCE(object.exact_revision_key,
                            substring(object.opaque_uri from '^s3://[^/]+/(.*)$')))=md5(incoming.object_key)
                        AND md5(COALESCE(object.exact_revision_version,object.s3_version_id))=md5(incoming.version_id)
                        AND COALESCE(object.exact_revision_key,
                            substring(object.opaque_uri from '^s3://[^/]+/(.*)$'))=incoming.object_key
                        AND COALESCE(object.exact_revision_version,object.s3_version_id)=incoming.version_id
                    UNION ALL
                    SELECT lower(reserved.provider)||'://' || witness.displaced_reclaim_bucket || '/'
                    FROM stage_import_exact_publication_reservations reserved
                    JOIN stage_import_exact_publication_acks ack USING(publication_id)
                    JOIN stage_import_exact_joined_selections witness
                        ON witness.candidate_publication_id=reserved.publication_id
                    WHERE witness.displaced_reclaim_reserved_at IS NOT NULL
                        AND reserved.provider=incoming.provider
                        AND md5(reserved.object_key)=md5(incoming.object_key)
                        AND reserved.object_key=incoming.object_key AND ack.version_id=incoming.version_id
                    UNION ALL
                    SELECT object.artifact_path FROM scalar_index_object_revisions object
                    WHERE (object.reclaim_reserved_at IS NOT NULL OR object.released_at IS NOT NULL)
                        AND object.provider=incoming.provider
                        AND md5(object.object_key)=md5(incoming.object_key)
                        AND md5(object.version_id)=md5(incoming.version_id)
                        AND object.object_key=incoming.object_key AND object.version_id=incoming.version_id
                    UNION ALL
                    SELECT rtrim(source.dataset_uri,'/') || '/' FROM managed_source_objects object
                    JOIN managed_source_publications source USING(fingerprint)
                    JOIN managed_source_cleanup_batches cleanup
                        ON cleanup.fingerprint=object.fingerprint AND cleanup.cleanup_id=object.cleanup_id
                    WHERE incoming.provider='S3' AND source.dataset_uri LIKE 's3://%'
                        AND source.exact_revision_scope_sha256 IS NULL AND object.exact_revision_provider IS NULL
                        AND object.cleanup_id IS NOT NULL AND object.s3_version_id IS NOT NULL
                        AND md5(object.s3_version_id)=md5(incoming.version_id)
                        AND object.s3_version_id=incoming.version_id
                        AND concat_ws('/',NULLIF(rtrim(substring(source.dataset_uri from '^s3://[^/]+/(.*)$'),'/'),''),
                            object.relative_path)=incoming.object_key
                ) retired ON TRUE
                LEFT JOIN storage_profile_revisions original
                    ON original.incarnation_id=incoming.incarnation
                    AND original.revision=incoming.revision AND original.storage_type=incoming.provider
                WHERE original.incarnation_id IS NULL OR starts_with(retired.dataset_uri,
                    lower(incoming.provider)||'://' || original.bucket || '/')
                LIMIT 1
                """)) {
            var unique = pins.stream().distinct().toList();
            query.setObject(1, unique.stream().map(pin -> pin.object().provider()).toArray(String[]::new));
            query.setObject(2, unique.stream().map(pin -> pin.object().objectKey()).toArray(String[]::new));
            query.setObject(3, unique.stream().map(pin -> pin.object().versionId()).toArray(String[]::new));
            query.setObject(4, unique.stream().map(pin -> pin.profileIncarnation().toString()).toArray(String[]::new));
            query.setObject(5, unique.stream().mapToLong(VersionPin::profileRevision).toArray());
            try (var result = query.executeQuery()) {
                if (result.next()) {
                    throw new IllegalStateException("Dataset media object version is held by exact cleanup");
                }
            }
        }
    }

    /** Veto exact physical versions under an existing Dataset media proof root. Caller holds the version fence. */
    public static boolean activeDatasetMedia(Connection connection, String provider, String bucket,
            List<ObjectVersion> revisions) throws SQLException {
        if (revisions.stream().anyMatch(revision -> !provider.equals(revision.provider()))) {
            throw new IllegalArgumentException("Dataset custody lookup requires one provider route");
        }
        if (revisions.isEmpty() || !hasLiveMediaOwners(connection)) return false;
        var keys = connection.createArrayOf("text", revisions.stream().map(ObjectVersion::objectKey).toArray());
        try {
            var versions = connection.createArrayOf("text",
                    revisions.stream().map(ObjectVersion::versionId).toArray());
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

    /**
     * A potentially unacknowledged registration in the single reserved extent-pack namespace.
     * An empty version means the original physical PUT has no acknowledged exact revision yet.
     */
    public record PackRegistration(String provider, String objectKey, String versionId) {
        private static final java.util.regex.Pattern EXTENT_PATH = java.util.regex.Pattern.compile(
                "(?:^|.*/)_pangrova/blob-extents/[0-9a-f]{64}/[0-9a-f]{64}\\.bin");

        public boolean reservedExtentPath() {
            return reservedExtentPath(provider, objectKey);
        }

        public static boolean reservedExtentPath(String provider, String objectKey) {
            return "S3".equals(provider) && objectKey != null && objectKey.contains("_pangrova/blob-extents/")
                    && EXTENT_PATH.matcher(objectKey).matches();
        }

        /** Use the original URI owner's existing canonical validator; JDBC support owns no storage parser. */
        public static java.util.Optional<PackRegistration> fromUri(String uri, String versionId,
                java.util.function.Function<String, java.net.URI> canonical) {
            if (uri == null || !uri.startsWith("s3://") || (!uri.contains("/_pangrova/blob-extents/")
                    && !ambiguousUri(uri))) {
                return java.util.Optional.empty();
            }
            // The original owner also rejects encoded/nonliteral aliases, rather
            // than letting a different spelling bypass the reserved prefix.
            var location = canonical.apply(uri);
            var candidate = new PackRegistration("S3", location.getRawPath().substring(1), versionId);
            return candidate.reservedExtentPath() ? java.util.Optional.of(candidate) : java.util.Optional.empty();
        }

        private static boolean ambiguousUri(String uri) {
            return uri.contains("%") || uri.contains("?") || uri.contains("#") || uri.contains("\\")
                    || uri.indexOf("//", 5) >= 0 || uri.contains("/../") || uri.contains("/./")
                    || uri.endsWith("/..") || uri.endsWith("/.");
        }
    }

    /**
     * All existing receipt owners use this same provider/key transaction lock. Deliberately
     * conservative across bucket/profile aliases. This is an extra, namespace-only key fence
     * needed for UNKNOWN registrations that cannot yet take the ordinary exact-version lock.
     */
    public static void lockExtentPackPaths(Connection connection, List<PackRegistration> registrations,
            boolean exclusive) throws SQLException {
        var packs = registrations.stream().filter(PackRegistration::reservedExtentPath).toList();
        if (packs.isEmpty()) return;
        if (connection.getAutoCommit()
                || connection.getTransactionIsolation() != Connection.TRANSACTION_READ_COMMITTED) {
            throw new IllegalStateException("Extent pack custody requires a READ COMMITTED transaction");
        }
        var identities = connection.createArrayOf("text", packs.stream()
                .map(pack -> "extent-pack-key:" + pack.provider() + ":" + pack.objectKey()).toArray());
        try (var query = connection.prepareStatement(exclusive ? EXCLUSIVE : SHARED)) {
            query.setArray(1, identities);
            query.execute();
        } finally {
            identities.free();
        }
    }

    /** Avoid creating a registration or stream in the ordinary per-object receipt hot path. */
    public static void requireExtentPackAvailable(Connection connection, String provider, String objectKey,
            String versionId) throws SQLException {
        if (PackRegistration.reservedExtentPath(provider, objectKey)) {
            requireExtentPackAvailable(connection, List.of(new PackRegistration(provider, objectKey, versionId)));
        }
    }

    /** New custody must recheck the original durable retirement after waiting for its shared path lock. */
    public static void requireExtentPackAvailable(Connection connection, List<PackRegistration> registrations)
            throws SQLException {
        var packs = registrations.stream().filter(PackRegistration::reservedExtentPath).distinct().toList();
        if (packs.isEmpty()) return;
        lockExtentPackPaths(connection, packs, false);
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM unnest(CAST(? AS text[]),CAST(? AS text[]),CAST(? AS text[]))
                    incoming(provider,object_key,version_id)
                JOIN managed_lance_blob_stage_members pack ON pack.provider=incoming.provider
                    AND md5(pack.object_key)=md5(incoming.object_key) AND pack.object_key=incoming.object_key
                    AND (incoming.version_id IS NULL OR incoming.version_id=''
                        OR pack.version_id=incoming.version_id)
                JOIN managed_lance_blob_retention retirement USING(fingerprint)
                WHERE pack.role='EXTENT_PACK' AND pack.state='VERIFIED'
                    AND retirement.terminal_state='ABORTED' AND retirement.retired_at IS NOT NULL
                LIMIT 1
                """)) {
            try (var providers = new SqlArray(connection.createArrayOf("text", packs.stream()
                            .map(PackRegistration::provider).toArray(String[]::new)));
                    var keys = new SqlArray(connection.createArrayOf("text", packs.stream()
                            .map(PackRegistration::objectKey).toArray(String[]::new)));
                    var versions = new SqlArray(connection.createArrayOf("text", packs.stream()
                            .map(PackRegistration::versionId).toArray(String[]::new)))) {
                query.setArray(1, providers.value());
                query.setArray(2, keys.value());
                query.setArray(3, versions.value());
                try (var rows = query.executeQuery()) {
                    if (rows.next()) throw new IllegalStateException("Original extent pack path is under retirement");
                }
            }
        }
    }

    private record SqlArray(java.sql.Array value) implements AutoCloseable {
        @Override public void close() throws SQLException { value.free(); }
    }

    /** Exact, validated provider object coordinates from an existing domain receipt. */
    public record ObjectVersion(String provider, String objectKey, String versionId) {}

    /** Version identity carried by a new pin and the original immutable profile receipt. */
    public record VersionPin(UUID profileIncarnation, long profileRevision, ObjectVersion object) {}
}
