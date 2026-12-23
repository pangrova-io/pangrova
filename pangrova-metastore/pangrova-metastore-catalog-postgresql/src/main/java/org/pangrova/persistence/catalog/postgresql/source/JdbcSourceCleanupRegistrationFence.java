package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourceObjectPage.ObjectReference;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/** Serializes exact sidecar cleanup versus new object registration for one literal dataset location. */
final class JdbcSourceCleanupRegistrationFence {
    private static final String LOCK = "SELECT pg_advisory_xact_lock(hashtextextended(?, 1406211451))";

    private JdbcSourceCleanupRegistrationFence() {}

    static void lock(Connection connection, SourcePublicationReservation reservation) throws SQLException {
        if (connection.getAutoCommit()
                || connection.getTransactionIsolation() != Connection.TRANSACTION_READ_COMMITTED) {
            throw new IllegalStateException("Source cleanup registration requires a READ COMMITTED transaction");
        }
        try (var query = connection.prepareStatement(LOCK)) {
            query.setString(1, reservation.base().datasetUri());
            query.execute();
        }
    }

    static void requireUnreserved(Connection connection, SourcePublicationReservation reservation,
            List<ObjectReference> page) throws SQLException {
        // The route fingerprint includes profile name and root; never use a different hash as
        // evidence of a different physical object at the same literal location. The version itself
        // can establish disjointness only when the new registration has an exact receipt.
        var paths = connection.createArrayOf("text", page.stream().map(ObjectReference::relativePath).toArray());
        try {
            var versions = connection.createArrayOf("text", page.stream()
                    .map(object -> reservation.receiptProtocol() == SourcePublicationReservation.WINNER_CHECKSUM_V3
                            && !object.winnerChecksumSha256().isEmpty() ? object.s3VersionId() : "")
                    .toArray());
            try (var query = connection.prepareStatement("""
                    SELECT 1 FROM unnest(CAST(? AS text[]),CAST(? AS text[])) AS incoming(path,version)
                    JOIN managed_source_objects older ON older.relative_path=incoming.path
                    JOIN managed_source_publications p ON p.fingerprint=older.fingerprint
                    JOIN managed_source_cleanup_batches b
                        ON b.fingerprint=older.fingerprint AND b.cleanup_id=older.cleanup_id
                    WHERE p.dataset_uri=? AND older.exact_revision_provider IS NOT NULL
                        AND (incoming.version='' OR older.exact_revision_version=incoming.version)
                    LIMIT 1
                    """)) {
                query.setArray(1, paths);
                query.setArray(2, versions);
                query.setString(3, reservation.base().datasetUri());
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
