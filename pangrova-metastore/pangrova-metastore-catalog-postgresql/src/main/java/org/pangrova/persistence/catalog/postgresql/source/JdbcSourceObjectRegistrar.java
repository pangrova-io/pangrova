package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;

import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;

/** Bounded exact page receipts and streamed object-membership sealing on the locked candidate transaction. */
final class JdbcSourceObjectRegistrar {
    private JdbcSourceObjectRegistrar() {}

    static void register(Connection connection, SourceCatalogDeployment deployment,
        SourcePublicationReservation reservation, PreparedSourcePublication header,
        SourceObjectPage page) throws SQLException {
        initializeHeader(connection, reservation, header);
        try (var statement = connection.prepareStatement("SELECT next_object_page,registered_count,state "
            + "FROM managed_source_publications WHERE fingerprint=?")) {
            statement.setString(1, reservation.fingerprint());
            try (var result = statement.executeQuery()) {
                if (!result.next()) throw new IllegalStateException("Source candidate is absent");
                int next = result.getInt(1);
                if (page.index() < next) {
                    requirePageReceipt(connection, reservation, page);
                    return;
                }
                if (page.index() != next || !result.getString(3).equals("PREPARING")
                    || result.getLong(2) + page.objects().size() > header.objectsCount()) {
                    throw new IllegalStateException("Source object page has a hole, exceeds its total or "
                        + "follows sealing");
                }
            }
        }
        if (page.index() > 0) requirePreviousCursor(connection, reservation.fingerprint(), page);
        boolean versioned = reservation.base().datasetUri().startsWith("s3://")
                || reservation.base().datasetUri().startsWith("oss://");
        if (versioned) {
            JdbcSourceCleanupRegistrationFence.lock(connection, reservation);
            JdbcSourceCleanupRegistrationFence.requireUnreserved(connection, reservation, page.objects());
        }
        for (var object : page.objects()) {
            if (!object.s3VersionId().isEmpty() && !reservation.base().datasetUri().startsWith("s3://")) {
                throw new IllegalArgumentException("S3 version supplied for a different storage authority");
            }
            requireUnaccepted(connection, deployment, reservation, object.relativePath());
            try (var statement = connection
                .prepareStatement("INSERT INTO "
                + "managed_source_objects(fingerprint,relative_path,size_bytes,purpose,s3_version_id,"
                + "exact_revision_provider,exact_revision_scope_sha256,exact_revision_key,exact_revision_version,"
                + "winner_write_sha256) VALUES(?,?,?,?,NULLIF(?,''),?,?,?,?,NULLIF(?,''))")) {
                int parameter = 1;
                statement.setString(parameter++, reservation.fingerprint());
                statement.setString(parameter++, object.relativePath());
                statement.setLong(parameter++, object.sizeBytes());
                statement.setString(parameter++, object.purpose().name());
                statement.setString(parameter++, object.s3VersionId());
                var revision = JdbcSourceRevisionReceipts.derive(reservation, object);
                statement.setString(parameter++, revision.map(value -> value.provider().name()).orElse(null));
                statement.setString(parameter++, revision.map(ExactObjectRevision::scopeSha256).orElse(null));
                statement.setString(parameter++, revision.map(ExactObjectRevision::objectKey).orElse(null));
                statement.setString(parameter++, revision.map(ExactObjectRevision::versionId).orElse(null));
                statement.setString(parameter, object.winnerChecksumSha256());
                statement.executeUpdate();
            }
        }
        try (var statement = connection
            .prepareStatement("INSERT INTO managed_source_object_pages(fingerprint,page_index,after_path,"
            + "last_path,object_count,page_sha256,is_last,exact_revision_sha256) VALUES(?,?,?,?,?,?,?,?)")) {
            statement.setString(1, reservation.fingerprint());
            statement.setInt(2, page.index());
            statement.setString(3, page.afterPath());
            statement.setString(4, page.lastPath());
            statement.setInt(5, page.objects().size());
            statement.setBytes(6, page.sha256());
            statement.setBoolean(7, page.last());
            statement.setBytes(8, JdbcSourceRevisionReceipts.page(reservation, page));
            statement.executeUpdate();
        }
        try (var statement = connection
            .prepareStatement("UPDATE managed_source_publications SET next_object_page=next_object_page+1,"
            + "registered_count=registered_count+? WHERE fingerprint=? AND state='PREPARING'")) {
            statement.setInt(1, page.objects().size());
            statement.setString(2, reservation.fingerprint());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Source object registration lost its candidate");
            }
        }
        if (page.last()) seal(connection, reservation, header);
    }

    private static void initializeHeader(Connection connection, SourcePublicationReservation reservation,
        PreparedSourcePublication header) throws SQLException {
        try (var statement = connection.prepareStatement("UPDATE managed_source_publications SET manifest_sha256=?,"
            + "manifest_size=?,naming_scheme=?,row_count=?,object_count=?,objects_sha256=? "
            + "WHERE fingerprint=? AND state='PREPARING' AND manifest_sha256 IS NULL")) {
            statement.setBytes(1, header.candidate().manifestSha256());
            statement.setLong(2, header.candidate().manifestSize());
            statement.setString(3, header.candidate().namingScheme());
            statement.setLong(4, header.rows());
            statement.setLong(5, header.objectsCount());
            statement.setBytes(6, header.objectsSha256());
            statement.setString(7, reservation.fingerprint());
            statement.executeUpdate();
        }
        requireHeader(connection, reservation, header, false);
    }

    static void requireHeader(Connection connection, SourcePublicationReservation reservation,
        PreparedSourcePublication header, boolean sealed) throws SQLException {
        byte[] exactProof;
        try (var statement = connection
            .prepareStatement("SELECT * FROM managed_source_publications WHERE fingerprint=?")) {
            statement.setString(1, reservation.fingerprint());
            try (var result = statement.executeQuery()) {
                if (!result.next() || (sealed && !result.getString("state").equals("PREPARED"))
                    || !Arrays.equals(result.getBytes("manifest_sha256"), header.candidate().manifestSha256())
                    || result.getLong("manifest_size") != header.candidate().manifestSize()
                    || !header.candidate().namingScheme().equals(result.getString("naming_scheme"))
                    || result.getLong("row_count") != header.rows() || result.getLong("object_count") != header
                    .objectsCount()
                    || !Arrays.equals(result.getBytes("objects_sha256"), header.objectsSha256())
                    || !header.inheritedMembership().equals(java.util.Objects.requireNonNullElse(
                    result.getString("inherited_membership"), ""))) {
                    throw new IllegalStateException("Source preparation header differs from the durable candidate");
                }
                exactProof = result.getBytes("exact_objects_sha256");
            }
        }
        if (sealed && !reservation.exactRevisionScopeSha256().isEmpty()
                && (exactProof == null
                    || !Arrays.equals(exactProof, verifyInventory(connection, reservation, header)))) {
            throw new IllegalStateException("Source exact revision proof differs from its sealed membership");
        }
    }

    private static void requirePreviousCursor(Connection connection, String fingerprint,
        SourceObjectPage page) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT last_path,is_last FROM managed_source_object_pages "
            + "WHERE fingerprint=? AND page_index=?")) {
            statement.setString(1, fingerprint);
            statement.setInt(2, page.index() - 1);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !result.getString(1).equals(page.afterPath()) || result.getBoolean(2)) {
                    throw new IllegalStateException("Source object page cursor differs from the exact "
                        + "previous receipt");
                }
            }
        }
    }

    private static void requirePageReceipt(Connection connection, SourcePublicationReservation reservation,
        SourceObjectPage page) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT after_path,last_path,object_count,page_sha256,is_last,"
            + "exact_revision_sha256 FROM managed_source_object_pages WHERE fingerprint=? AND page_index=?")) {
            statement.setString(1, reservation.fingerprint());
            statement.setInt(2, page.index());
            try (var result = statement.executeQuery()) {
                if (!result.next() || !result.getString(1).equals(page.afterPath()) || !result.getString(2)
                    .equals(page.lastPath())
                    || result.getInt(3) != page.objects().size() || !Arrays.equals(result.getBytes(4), page
                    .sha256())
                    || result.getBoolean(5) != page.last()
                    || !Arrays.equals(result.getBytes(6), JdbcSourceRevisionReceipts.page(reservation, page))) {
                    throw new IllegalStateException("Source object page replay conflicts with its immutable receipt");
                }
            }
        }
    }

    private static void requireUnaccepted(Connection connection, SourceCatalogDeployment deployment,
        SourcePublicationReservation reservation, String path) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT 1 FROM managed_source_objects o "
            + "JOIN managed_source_publications p USING(fingerprint) WHERE p.catalog_name=? "
            + "AND p.catalog_incarnation=? AND p.tenant_id=? AND p.table_id=? AND o.relative_path=? "
            + "AND (p.state='ACCEPTED' OR o.cleanup_id IS NOT NULL) LIMIT 1")) {
            statement.setString(1, deployment.catalog());
            statement.setString(2, deployment.incarnation());
            statement.setString(3, reservation.base().key().tenant());
            statement.setString(4, reservation.base().tableId());
            statement.setString(5, path);
            try (var result = statement.executeQuery()) {
                if (result.next()) throw new IllegalStateException("New source object is owned by accepted history");
            }
        }
    }

    private static void seal(Connection connection, SourcePublicationReservation reservation,
        PreparedSourcePublication header) throws SQLException {
        byte[] exactProof = verifyInventory(connection, reservation, header);
        try (var statement = connection.prepareStatement(
                "UPDATE managed_source_publications SET state='PREPARED',exact_objects_sha256=? "
                + "WHERE fingerprint=? AND state='PREPARING' AND registered_count=object_count")) {
            statement.setBytes(1, exactProof);
            statement.setString(2, reservation.fingerprint());
            if (statement.executeUpdate() != 1) throw new IllegalStateException("Source object proof cannot be sealed");
        }
    }

    private static byte[] verifyInventory(Connection connection, SourcePublicationReservation reservation,
            PreparedSourcePublication header) throws SQLException {
        var digest = Sha256Digests.sha256();
        var exactDigest = JdbcSourceRevisionReceipts.begin(reservation);
        long count = 0;
        boolean manifest = false;
        try (var statement = connection
            .prepareStatement("SELECT relative_path,size_bytes,purpose,s3_version_id,"
            + "exact_revision_provider,exact_revision_scope_sha256,exact_revision_key,exact_revision_version,"
            + "winner_write_sha256 FROM managed_source_objects "
            + "WHERE fingerprint=? ORDER BY relative_path COLLATE \"C\"")) {
            statement.setString(1, reservation.fingerprint());
            statement.setFetchSize(SourceObjectPage.MAX_PAGE_OBJECTS);
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    var object = JdbcSourceRevisionReceipts.object(result);
                    digest.update(SourceObjectPage.proof(object));
                    var stored = JdbcSourceRevisionReceipts.restore(result);
                    if (!stored.equals(JdbcSourceRevisionReceipts.derive(reservation, object))) {
                        throw new IllegalStateException(
                                "Source typed receipt differs from the original winning version");
                    }
                    JdbcSourceRevisionReceipts.update(exactDigest, reservation, object, stored);
                    count = Math.addExact(count, 1);
                    manifest |= object.purpose() == SourceObjectPurpose.SOURCE && object.relativePath()
                        .equals(reservation.manifestRelativePath())
                        && object.sizeBytes() == header.candidate().manifestSize();
                }
            }
        }
        if (!manifest || count != header.objectsCount() || !Arrays.equals(digest.digest(), header.objectsSha256())) {
            throw new IllegalStateException("Complete source object proof omits the manifest or differs from "
                + "SDK count/digest");
        }
        return exactDigest == null ? null : exactDigest.digest();
    }
}
