package org.pangrova.persistence.indexing.postgresql.metadata;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.persistence.catalog.api.exception.MetastoreException;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectReceipt;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectScope;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.ObjectVersion;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

/** Retain the one provider version across scalar write, mapping handoff and exact reclamation. */
final class JdbcScalarObjectRevisions extends JdbcIndexMetadataStoreBase {
    private static final String IDENTITY = """
            r.artifact_digest=? AND r.artifact_path=? AND r.tenant_id=? AND r.catalog_name=? AND r.schema_name=?
            AND r.catalog_incarnation=? AND r.catalog_revision=? AND r.released_at IS NULL
            """;
    private static final String INTENT = """
            i.artifact_digest=r.artifact_digest AND i.artifact_path=r.artifact_path AND i.index_id=r.index_id
            AND i.generation=r.generation AND i.attempt_owner=r.attempt_owner AND i.data_file_path=r.data_file_path
            """;
    private static final String OWNER = """
            FROM scalar_index_object_revisions r JOIN index_descriptors d ON d.index_id=r.descriptor_ref
              AND d.tenant_id=r.tenant_id AND d.catalog_name=r.catalog_name AND d.schema_name=r.schema_name
              AND d.table_name=r.table_name WHERE r.version_id IS NOT NULL AND
            """ + IDENTITY;
    private static final String MAPPING = """
            SELECT 1 FROM index_file_mappings m WHERE md5(m.index_file_path)=md5(r.artifact_path)
             AND m.index_file_path=r.artifact_path
            """;
    private static final String READABLE = " AND (EXISTS (" + MAPPING + """
                AND m.index_id=r.index_id AND m.data_file_path=r.data_file_path
                AND m.index_size_bytes=r.size_bytes AND lower(m.checksum)=r.sha256)
              OR EXISTS (SELECT 1 FROM scalar_index_artifact_intents i WHERE
            """ + INTENT + " AND i.state IN ('WRITING','DRAINED')))";
    private static final String RECLAIMABLE = " AND NOT EXISTS (" + MAPPING + ") AND ("
            + "EXISTS (SELECT 1 FROM scalar_index_artifact_intents i WHERE " + INTENT + """
               AND i.state='DELETE_PENDING' AND NOT EXISTS (
                 SELECT 1 FROM index_build_claims c WHERE c.index_id=i.index_id AND c.generation=i.generation
                    AND c.owner_id=i.attempt_owner) FOR SHARE OF i)
             OR EXISTS (SELECT 1 FROM mapped_index_artifact_retirements a WHERE a.state='PENDING'
                AND a.artifact_digest=r.artifact_digest AND a.artifact_path=r.artifact_path
                AND a.index_id=r.index_id AND a.descriptor_ref=r.index_id AND a.data_file_path=r.data_file_path
                AND a.tenant_id=r.tenant_id AND a.catalog_name=r.catalog_name AND a.schema_name=r.schema_name
                AND a.table_name=r.table_name AND NOT EXISTS (
                    SELECT 1 FROM scalar_index_artifact_intents i WHERE i.artifact_digest=r.artifact_digest)
                FOR SHARE OF a))
            """;

    private static final String SELECT_REVISION =
            "SELECT r.provider,r.scope_sha256,r.object_key,r.version_id,r.size_bytes,r.sha256 " + OWNER;
    private static final String SELECT_READABLE_REVISION = SELECT_REVISION + READABLE;
    private static final String SELECT_RECLAIMABLE_REVISION = SELECT_REVISION + RECLAIMABLE;

    JdbcScalarObjectRevisions(DataSource source) {
        super(source);
    }

    void claim(ObjectScope scope, String path, ExactObjectRevision.Target target, String sha256) {
        if (!target.matchesUri(StorageObjectScope.canonical(target.provider().name().toLowerCase(Locale.ROOT), path))
                || target.sizeBytes() <= 0 || !Sha256Digests.isSha256Hex(sha256)) {
            throw new IllegalArgumentException("Scalar PUT differs from the reserved object target");
        }
        int count = updateWithPackCustody(new PackRegistration(target.provider().name(), target.objectKey(), null), """
                INSERT INTO scalar_index_object_revisions(artifact_digest,artifact_path,index_id,descriptor_ref,
                    generation,attempt_owner,data_file_path,tenant_id,catalog_name,schema_name,table_name,
                    catalog_incarnation,catalog_revision,provider,scope_sha256,object_key,size_bytes,sha256)
                SELECT i.artifact_digest,i.artifact_path,d.index_id,d.index_id,i.generation,i.attempt_owner,
                    i.data_file_path,d.tenant_id,d.catalog_name,d.schema_name,d.table_name,?,?,?,?,?,?,?
                FROM scalar_index_artifact_intents i JOIN index_descriptors d USING(index_id)
                WHERE i.artifact_digest=? AND i.artifact_path=? AND i.state='WRITING'
                  AND d.tenant_id=? AND d.catalog_name=? AND d.schema_name=?
                ON CONFLICT(artifact_digest) DO NOTHING
                """, query -> {
                int i = 1;
                query.setString(i++, scope.incarnation());
                query.setLong(i++, scope.revision());
                query.setString(i++, target.provider().name());
                query.setString(i++, target.scopeSha256());
                query.setString(i++, target.objectKey());
                query.setLong(i++, target.sizeBytes());
                query.setString(i++, sha256);
                bindScope(query, i, scope, path);
            });
        if (count != 1) throw new IllegalStateException("Scalar PUT requires a fresh original WRITING intent");
    }

    void record(ObjectScope scope, String path, ObjectReceipt receipt) {
        var revision = receipt.object();
        var sql = "UPDATE scalar_index_object_revisions r SET version_id=? WHERE " + IDENTITY + """
                AND r.version_id IS NULL AND r.provider=? AND r.scope_sha256=? AND r.object_key=?
                AND r.size_bytes=? AND r.sha256=?
                """;
        var pack = new PackRegistration(revision.provider().name(), revision.objectKey(), revision.versionId());
        int count = updateWithPackCustody(pack, sql, query -> {
            query.setString(1, revision.versionId());
            int i = bindIdentity(query, 2, scope, path);
            query.setString(i++, revision.provider().name());
            query.setString(i++, revision.scopeSha256());
            query.setString(i++, revision.objectKey());
            query.setLong(i++, revision.sizeBytes());
            query.setString(i, receipt.sha256());
        });
        if (count != 1 && !require(scope, path, false).equals(receipt)) {
            throw new IllegalStateException("Scalar object differs from the original PUT receipt");
        }
    }

    private int updateWithPackCustody(PackRegistration pack, String sql, SqlConsumer binder) {
        if (!pack.reservedExtentPath()) return executeUpdateCount(sql, binder);
        try (var c = dataSource().getConnection()) {
            c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            c.setAutoCommit(false);
            try {
                JdbcObjectVersionCustodyFence.requireExtentPackAvailable(c, List.of(pack));
                final int count;
                try (var query = c.prepareStatement(sql)) {
                    binder.accept(query);
                    count = query.executeUpdate();
                }
                c.commit();
                return count;
            } catch (SQLException | RuntimeException failure) {
                rollbackAfterFailure(c, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Could not register original scalar extent path", failure);
        }
    }

    ObjectReceipt require(ObjectScope scope, String path, boolean reclaim) {
        try (var c = dataSource().getConnection()) {
            c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            c.setAutoCommit(false);
            try {
                if (reclaim) lockReclamation(c, scope, path);
                var result = read(c, scope, path, reclaim);
                c.commit();
                return result;
            } catch (SQLException | RuntimeException failure) {
                rollbackAfterFailure(c, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Could not resolve exact scalar artifact ownership", failure);
        }
    }

    void reserveReclaim(ObjectScope scope, String path, ObjectReceipt expected) {
        try (var c = dataSource().getConnection()) {
            c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            c.setAutoCommit(false);
            try {
                lockReclamation(c, scope, path);
                var receipt = read(c, scope, path, true);
                if (!receipt.equals(expected)) {
                    throw new IllegalStateException("Scalar reclamation receipt differs from its original owner");
                }
                var revision = receipt.object();
                String provider = revision.provider().name();
                String bucket = StorageObjectScope.canonical(provider.toLowerCase(Locale.ROOT), path).getHost();
                var versions = List.of(new ObjectVersion(provider, revision.objectKey(), revision.versionId()));
                JdbcObjectVersionCustodyFence.lock(c, versions, true);
                if (JdbcObjectVersionCustodyFence.activeDatasetMedia(c, provider, bucket, versions)) {
                    throw new IllegalStateException("Scalar artifact is retained by a Dataset media owner");
                }
                try (var mark = c.prepareStatement("UPDATE scalar_index_object_revisions r "
                        + "SET reclaim_reserved_at=COALESCE(reclaim_reserved_at,clock_timestamp()) WHERE "
                        + IDENTITY)) {
                    bindIdentity(mark, 1, scope, path);
                    if (mark.executeUpdate() != 1) {
                        throw new IllegalStateException("No current scalar reclamation owner");
                    }
                }
                c.commit();
            } catch (SQLException | RuntimeException failure) {
                rollbackAfterFailure(c, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new MetastoreException("Could not reserve exact scalar artifact reclamation", failure);
        }
    }

    private static void lockReclamation(Connection c, ObjectScope scope, String path) throws SQLException {
        // Same ordering as mapping retirement. Recheck references with a fresh statement snapshot after both locks.
        try (var lock = c.prepareStatement("SELECT 1 " + OWNER + " FOR UPDATE OF d")) {
            bindIdentity(lock, 1, scope, path);
            try (var rows = lock.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("No exact scalar object owner");
            }
        }
        JdbcMappedArtifactRetirementStore.lockPaths(c, List.of(path));
    }

    private static ObjectReceipt read(Connection c, ObjectScope scope, String path, boolean reclaim)
            throws SQLException {
        try (var query = reclaim
                ? c.prepareStatement(SELECT_RECLAIMABLE_REVISION)
                : c.prepareStatement(SELECT_READABLE_REVISION)) {
            bindIdentity(query, 1, scope, path);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("No exact scalar object authorization");
                var revision = new ExactObjectRevision(StorageType.valueOf(rows.getString(1)), rows.getString(2),
                        rows.getString(3), rows.getString(4), rows.getLong(5));
                return new ObjectReceipt(revision, rows.getString(6));
            }
        }
    }

    private static int bindIdentity(PreparedStatement query, int offset, ObjectScope scope, String path)
            throws SQLException {
        int i = bindScope(query, offset, scope, path);
        query.setString(i++, scope.incarnation());
        query.setLong(i++, scope.revision());
        return i;
    }

    private static int bindScope(PreparedStatement query, int offset, ObjectScope scope, String path)
            throws SQLException {
        int i = offset;
        query.setString(i++, Sha256Digests.sha256Hex(path));
        query.setString(i++, path);
        query.setString(i++, scope.tenant());
        query.setString(i++, scope.catalog());
        query.setString(i++, scope.schema());
        return i;
    }
}
