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
        return org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.activeDatasetMedia(
                connection, provider, bucket, revisions.stream().map(revision ->
                        new org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.ObjectVersion(
                                revision.provider().name(), revision.objectKey(), revision.versionId())).toList());
    }
}
