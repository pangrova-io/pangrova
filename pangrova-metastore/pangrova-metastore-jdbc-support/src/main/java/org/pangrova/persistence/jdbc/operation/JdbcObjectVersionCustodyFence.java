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
     * Protects all new media pins against existing or concurrently reserved exact cleanup, including Blob retirement.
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
                        AND (retirement.terminal_state='ABORTED' OR object.role IN ('MANIFEST','TRANSACTION'))
                        AND object.provider=incoming.provider
                        AND md5(object.object_key)=md5(incoming.object_key)
                        AND md5(object.version_id)=md5(incoming.version_id)
                        AND object.object_key=incoming.object_key AND object.version_id=incoming.version_id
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

    /** Exact, validated provider object coordinates from an existing domain receipt. */
    public record ObjectVersion(String provider, String objectKey, String versionId) {}

    /** Version identity carried by a new pin and the original immutable profile receipt. */
    public record VersionPin(UUID profileIncarnation, long profileRevision, ObjectVersion object) {}
}
