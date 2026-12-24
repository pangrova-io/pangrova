package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.SourceObjectPage.ObjectReference;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** Serializes exact sidecar cleanup versus new object registration for one literal dataset location. */
final class JdbcSourceCleanupRegistrationFence {
    private static final String LOCK = "SELECT pg_advisory_xact_lock(hashtextextended(?, 1406211451))";
    private static final String LOCK_ANCESTORS = """
            SELECT pg_advisory_xact_lock_shared(hashtextextended(path, 1406211451))
            FROM unnest(CAST(? AS text[])) WITH ORDINALITY AS roots(path, depth)
            ORDER BY depth
            """;

    private JdbcSourceCleanupRegistrationFence() {}

    static void lock(Connection connection, SourcePublicationReservation reservation) throws SQLException {
        if (connection.getAutoCommit()
                || connection.getTransactionIsolation() != Connection.TRANSACTION_READ_COMMITTED) {
            throw new IllegalStateException("Source cleanup registration requires a READ COMMITTED transaction");
        }
        var scope = scope(reservation);
        // Every managed transaction writes one candidate or reserves one cleanup. Lock its
        // parents in increasing depth order, then its own root. Two sibling roots can still
        // register concurrently; a parent/child pair must not race on a shared provider key.
        var names = connection.createArrayOf("text", scope.ancestors().toArray());
        try (var query = connection.prepareStatement(LOCK_ANCESTORS)) {
            query.setArray(1, names);
            query.execute();
        } finally {
            names.free();
        }
        try (var query = connection.prepareStatement(LOCK)) {
            query.setString(1, scope.location());
            query.execute();
        }
    }

    static StoragePrefix scope(SourcePublicationReservation reservation) {
        String location = reservation.base().datasetUri();
        var provider = StorageObjectScope.requireRemoteProvider(location);
        String scheme = provider.name().toLowerCase(Locale.ROOT);
        var canonical = StorageObjectScope.canonical(scheme, location);
        return new StoragePrefix(provider.name(), scheme + "://" + canonical.getRawAuthority() + "/",
                canonical.getRawPath().substring(1).replaceAll("/+$", ""));
    }

    record StoragePrefix(String provider, String bucketPrefix, String rootKey) {
        String location() { return bucketPrefix + rootKey; }

        List<String> ancestors() {
            if (rootKey.isEmpty()) return List.of();
            var parents = new ArrayList<String>();
            parents.add(bucketPrefix);
            for (int separator = rootKey.indexOf('/'); separator >= 0;
                    separator = rootKey.indexOf('/', separator + 1)) {
                parents.add(bucketPrefix + rootKey.substring(0, separator));
            }
            return parents;
        }

        String objectKey(String relativePath) {
            return rootKey.isEmpty() ? relativePath : rootKey + "/" + relativePath;
        }
    }

    static void requireUnreserved(Connection connection, SourcePublicationReservation reservation,
            List<ObjectReference> page) throws SQLException {
        // The route fingerprint includes profile name and root; never use a different hash as
        // evidence of a different physical object at a potentially overlapping bucket path. The version itself
        // can establish disjointness only when the new registration has an exact receipt.
        var scope = scope(reservation);
        var packs = page.stream().filter(object -> PackRegistration.reservedExtentPath(scope.provider(),
                        scope.objectKey(object.relativePath())))
                .map(object -> new PackRegistration(scope.provider(), scope.objectKey(object.relativePath()),
                reservation.receiptProtocol() == SourcePublicationReservation.WINNER_CHECKSUM_V3
                        && !object.winnerChecksumSha256().isEmpty() ? object.s3VersionId() : null)).toList();
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(connection, packs);
        var paths = connection.createArrayOf("text", page.stream()
                .map(object -> scope.objectKey(object.relativePath())).toArray());
        try {
            var versions = connection.createArrayOf("text", page.stream()
                    .map(object -> reservation.receiptProtocol() == SourcePublicationReservation.WINNER_CHECKSUM_V3
                            && !object.winnerChecksumSha256().isEmpty() ? object.s3VersionId() : "")
                    .toArray());
            try (var query = connection.prepareStatement("""
                    SELECT 1 FROM unnest(CAST(? AS text[]),CAST(? AS text[])) AS incoming(path,version)
                    JOIN LATERAL (
                        SELECT 1 FROM managed_source_objects older
                        JOIN managed_source_publications p ON p.fingerprint=older.fingerprint
                        JOIN managed_source_cleanup_batches b
                            ON b.fingerprint=older.fingerprint AND b.cleanup_id=older.cleanup_id
                        WHERE starts_with(p.dataset_uri,?) AND older.exact_revision_provider=?
                            AND older.exact_revision_key=incoming.path
                            AND (incoming.version='' OR older.exact_revision_version=incoming.version)
                        UNION ALL
                        SELECT 1 FROM managed_source_objects older
                        JOIN managed_source_publications p ON p.fingerprint=older.fingerprint
                        JOIN managed_source_cleanup_batches b
                            ON b.fingerprint=older.fingerprint AND b.cleanup_id=older.cleanup_id
                        WHERE starts_with(p.dataset_uri,?) AND ?='S3'
                            AND p.exact_revision_scope_sha256 IS NULL AND older.exact_revision_provider IS NULL
                            AND older.s3_version_id IS NOT NULL
                            AND concat_ws('/',NULLIF(rtrim(substring(p.dataset_uri from '^s3://[^/]+/(.*)$'),'/'),''),
                                older.relative_path)=incoming.path
                            AND (incoming.version='' OR (md5(older.s3_version_id)=md5(incoming.version)
                                AND older.s3_version_id=incoming.version))
                    ) held ON TRUE
                    LIMIT 1
                    """)) {
                query.setArray(1, paths);
                query.setArray(2, versions);
                query.setString(3, scope.bucketPrefix());
                query.setString(4, scope.provider());
                query.setString(5, scope.bucketPrefix());
                query.setString(6, scope.provider());
                try (var result = query.executeQuery()) {
                    if (result.next()) {
                        throw new IllegalStateException("Source object version is held by exact cleanup");
                    }
                }
            } finally {
                versions.free();
            }
        } finally {
            paths.free();
        }
    }
}
