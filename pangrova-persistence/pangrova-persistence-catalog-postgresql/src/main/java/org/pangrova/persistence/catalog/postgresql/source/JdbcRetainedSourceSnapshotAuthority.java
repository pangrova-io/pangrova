package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.catalog.postgresql.enums.PublicationSelection;
import org.pangrova.persistence.catalog.postgresql.enums.RetainedSourceSnapshotOperation;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog.GenerationOutputRetirement;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.TableIdentity;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.HexFormat;
import java.util.Optional;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import java.sql.SQLException;

/** Exact immutable accepted-membership holds, isolated from catalog head and write publication logic. */
final class JdbcRetainedSourceSnapshotAuthority {

    private JdbcRetainedSourceSnapshotAuthority() {}

    record Hold(SourceTableKey key, SnapshotPinOwner owner, RetainedSourceSnapshotOperation operation) {
        boolean releasing() { return operation == RetainedSourceSnapshotOperation.RELEASE; }
    }

    @FunctionalInterface
    interface HeadReader {
        SourceTableState read(Connection c, SourceTableKey key) throws SQLException;
    }

    @FunctionalInterface
    interface SnapshotReader {
        SourceSnapshot read(ResultSet row) throws SQLException;
    }

    @FunctionalInterface
    interface ScopeVerifier {
        void require(Connection c, SourceSnapshot snapshot) throws SQLException;
    }

    record ReadAccess(HeadReader head, SnapshotReader snapshot, ScopeVerifier scope) {}

    /** Existing physical-table selector. Acquisition locks its live incarnation before the publication. */
    static SourceSnapshot byTable(Connection c, SourceCatalogDeployment deployment, Hold hold, long version,
            TableIdentity identity, ReadAccess reads) throws SQLException {
        requireRetainedNamespace(c, deployment, hold, identity.location());
        var live = hold.releasing() ? null : reads.head().read(c, hold.key());
        if (!hold.releasing()) {
            requireVisible(live, identity.formatTableUuid(), identity.location());
        }
        SourceSnapshot accepted;
        try (var query = c.prepareStatement("SELECT * FROM managed_source_publications WHERE "
                + "catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND schema_name=? AND table_name=? "
                + "AND table_id=? AND dataset_uri=? AND published_version=? AND state='ACCEPTED' FOR UPDATE")) {
            bindScope(query, deployment, hold.key());
            query.setString(6, identity.formatTableUuid());
            query.setString(7, identity.location());
            query.setLong(8, version);
            accepted = selected(query, reads.snapshot());
        }
        if (!hold.releasing()) requireVisibleVersion(live, accepted.table());
        if (!HexFormat.of().formatHex(accepted.table().schemaSha256()).equals(identity.schemaFingerprint())) {
            throw new IllegalStateException("Retained source schema differs from accepted membership");
        }
        return applyScoped(c, hold, accepted, reads);
    }

    /** Locate a generation-specific active owner before any public selection or metadata-only release. */
    static Optional<SourceSnapshot> generationOutput(Connection c, SourceCatalogDeployment deployment,
            SourceTableKey key, RetainedGenerationOutput.Receipt receipt, ReadAccess reads) throws SQLException {
        return generationOwner(c, deployment, key, receipt, reads, false)
                .map(GenerationOutputRetirement::snapshot);
    }

    /** The same immutable owner lookup accepts a tombstone only for the absent-head retirement. */
    static Optional<GenerationOutputRetirement> generationRetirement(Connection c,
            SourceCatalogDeployment deployment, SourceTableKey key, RetainedGenerationOutput.Receipt receipt,
            ReadAccess reads) throws SQLException {
        return generationOwner(c, deployment, key, receipt, reads, true);
    }

    private static Optional<GenerationOutputRetirement> generationOwner(Connection c,
            SourceCatalogDeployment deployment, SourceTableKey key, RetainedGenerationOutput.Receipt receipt,
            ReadAccess reads, boolean retiring) throws SQLException {
        if (retiring && reads.head().read(c, key) != null) return Optional.empty();
        var owner = receipt.owner().requireMaterializationGeneration();
        try (var statement = c.prepareStatement("""
                SELECT p.*, h.released_at AS generation_released_at
                  FROM managed_source_retained_snapshot_pins h
                JOIN managed_source_publications p
                  ON (p.catalog_name,p.catalog_incarnation,p.tenant_id,p.table_id,p.published_version,p.fingerprint)
                   = (h.catalog_name,h.catalog_incarnation,h.tenant_id,h.table_id,h.published_version,h.fingerprint)
                WHERE h.catalog_name=? AND h.catalog_incarnation=? AND h.tenant_id=?
                  AND h.fingerprint=? AND h.published_version=?
                  AND h.owner_namespace=? AND h.owner_generation=? AND h.owner_attempt=?
                """
                + (retiring ? "" : " AND h.released_at IS NULL")
                + " FOR SHARE OF h,p")) {
            statement.setString(1, deployment.catalog());
            statement.setString(2, deployment.incarnation());
            statement.setString(3, key.tenant());
            // Existing V168 active-fingerprint index bounds the exact generation lookup.
            statement.setString(4, receipt.fingerprint());
            statement.setLong(5, receipt.version());
            statement.setString(6, owner.indexId());
            statement.setInt(7, owner.generation());
            statement.setString(8, owner.attemptId());
            try (var row = statement.executeQuery()) {
                if (!row.next()) return Optional.empty();
                if (retiring && row.getLong("catalog_revision") != deployment.revision()) {
                    return Optional.empty();
                }
                if (!"ACCEPTED".equals(row.getString("state"))
                        || !key.table().schema().equals(row.getString("schema_name"))
                        || !key.table().table().equals(row.getString("table_name"))
                        || receipt.version() != row.getLong("published_version")
                        || !Sha256Digests.equalSha256(receipt.fingerprint(), row.getString("fingerprint"))
                        || !Sha256Digests.equalSha256(receipt.manifestSha256(),
                                HexFormat.of().formatHex(row.getBytes("manifest_sha256")))) {
                    throw new IllegalStateException("Retained generation owner differs from its original receipt");
                }
                var result = new GenerationOutputRetirement(
                        reads.snapshot().read(row), row.getTimestamp("generation_released_at") != null);
                if (row.next()) throw new IllegalStateException("Generation owner has multiple retained publications");
                return Optional.of(result);
            }
        }
    }

    /** Exact immutable publication selector; all proof/scope checks precede the owner mutation. */
    static SourceSnapshot byPublication(Connection c, SourceCatalogDeployment deployment, Hold hold,
            SourceRetentionIdentity expected, ReadAccess reads) throws SQLException {
        return byPublication(c, deployment, hold, expected, reads, PublicationSelection.ORDINARY);
    }

    /** Private current original held-source cohort; ordinary retained selectors remain unchanged. */
    static SourceSnapshot byCurrentOriginalOssBlob(Connection c, SourceCatalogDeployment deployment, Hold hold,
            SourceRetentionIdentity expected, ReadAccess reads) throws SQLException {
        if (hold.releasing()) throw new IllegalArgumentException("Original current source acquisition only");
        return byPublication(c, deployment, hold, expected, reads, PublicationSelection.CURRENT_OSS_BLOB);
    }

    /** The independent OSS Blob reader can pin a sealed historical member, not a newer generation. */
    static SourceSnapshot byHistoricalOriginalOssBlob(Connection c, SourceCatalogDeployment deployment, Hold hold,
            SourceRetentionIdentity expected, ReadAccess reads) throws SQLException {
        if (hold.releasing()) throw new IllegalArgumentException("Original historical source acquisition only");
        return byPublication(c, deployment, hold, expected, reads, PublicationSelection.HISTORICAL_OSS_BLOB);
    }

    static SourceSnapshot byObservedOssBtree(Connection c, SourceCatalogDeployment deployment, Hold hold,
            SourceRetentionIdentity expected, ReadAccess reads) throws SQLException {
        return byPublication(c, deployment, hold, expected, reads, PublicationSelection.OBSERVED_OSS_BTREE);
    }

    private static SourceSnapshot byPublication(Connection c, SourceCatalogDeployment deployment, Hold hold,
            SourceRetentionIdentity expected, ReadAccess reads, PublicationSelection selection) throws SQLException {
        // Same head-before-publication lock order as the physical-table acquisition. Release never selects HEAD.
        var live = hold.releasing() ? null : reads.head().read(c, hold.key());
        SourceSnapshot accepted;
        try (var query = c.prepareStatement("SELECT * FROM managed_source_publications WHERE "
                + "catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND schema_name=? AND table_name=? "
                + "AND fingerprint=? AND published_version=? AND state='ACCEPTED' FOR UPDATE")) {
            bindScope(query, deployment, hold.key());
            query.setString(6, expected.membershipId());
            query.setLong(7, expected.version());
            accepted = selected(query, reads.snapshot());
        }
        if (!expected.equals(SourceRetentionIdentity.from(accepted.reference()))) {
            throw new IllegalStateException("Exact retained publication proof differs from accepted membership");
        }
        var table = accepted.table();
        if (!hold.releasing()) {
            if (selection == PublicationSelection.ORDINARY) {
                requireRetainedNamespace(c, deployment, hold, table.datasetUri());
            } else if (selection == PublicationSelection.OBSERVED_OSS_BTREE) {
                if (!table.datasetUri().startsWith("oss://")
                        || !JdbcSourceExactClosures.isObservedOssBtree(c, accepted.reference())) {
                    throw new IllegalStateException("Missing original OSS BTree observation");
                }
            } else if (!table.datasetUri().startsWith("oss://")
                    || (selection == PublicationSelection.CURRENT_OSS_BLOB
                        && (live == null || live.version() != table.version()))) {
                throw new IllegalArgumentException(
                        "Original OSS held media requires its qualified history or current parent");
            }
            requireVisibleVersion(live, table);
        }
        // Exact owner release is metadata-only after upper-level drain. The original accepted
        // membership and guarded catalog/tenant remain authoritative even if its route changed.
        return applyScoped(c, hold, accepted, reads);
    }

    private static void requireRetainedNamespace(Connection c, SourceCatalogDeployment deployment,
            Hold hold, String datasetUri) throws SQLException {
        if (hold.owner().isTrainingDataset() && datasetUri.startsWith("oss://")) {
            // Scope verification still requires the original ordinary seal before a pin can be used.
            JdbcSourceNamespace.projectManagedOssWriteLocation(c, deployment, hold.key().tenant(), datasetUri);
            return;
        }
        JdbcSourceNamespace.requireCurrent(c, deployment, datasetUri);
    }

    private static void requireVisible(SourceTableState live, String tableId, String location) {
        if (live == null || !live.tableId().equals(tableId) || !live.datasetUri().equals(location)) {
            throw new IllegalStateException("Retained source incarnation is no longer visible");
        }
    }

    private static void requireVisibleVersion(SourceTableState live, SourceTableState accepted) {
        requireVisible(live, accepted.tableId(), accepted.datasetUri());
        if (live.generation() != accepted.generation() || live.version() < accepted.version()) {
            throw new IllegalStateException("Retained source incarnation is no longer visible");
        }
    }

    private static void bindScope(PreparedStatement query, SourceCatalogDeployment deployment, SourceTableKey key)
            throws SQLException {
        query.setString(1, deployment.catalog());
        query.setString(2, deployment.incarnation());
        query.setString(3, key.tenant());
        query.setString(4, key.table().schema());
        query.setString(5, key.table().table());
    }

    private static SourceSnapshot selected(PreparedStatement query, SnapshotReader reader) throws SQLException {
        try (var row = query.executeQuery()) {
            if (!row.next()) throw new IllegalStateException("Exact retained membership is absent");
            return reader.read(row);
        }
    }

    private static SourceSnapshot applyScoped(Connection c, Hold hold, SourceSnapshot accepted, ReadAccess reads)
            throws SQLException {
        if (!hold.releasing()) reads.scope().require(c, accepted);
        apply(c, accepted, hold.owner(), hold.operation());
        return accepted;
    }

    static void apply(Connection connection, SourceSnapshot accepted, SnapshotPinOwner owner,
            RetainedSourceSnapshotOperation operation)
            throws SQLException {
        String predicate = "catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND table_id=? "
                + "AND published_version=? AND fingerprint=? AND owner_namespace=? "
                + "AND owner_generation=? AND owner_attempt=?";
        if (operation == RetainedSourceSnapshotOperation.PIN) {
            try (var statement = connection.prepareStatement(
                    "INSERT INTO managed_source_retained_snapshot_pins "
                    + "(catalog_name,catalog_incarnation,tenant_id,table_id,published_version,fingerprint,"
                    + "owner_namespace,owner_generation,owner_attempt) VALUES (?,?,?,?,?,?,?,?,?) "
                    + "ON CONFLICT DO NOTHING")) {
                bindRetention(statement, accepted, owner);
                statement.executeUpdate();
            }
        }
        if (operation == RetainedSourceSnapshotOperation.RELEASE) {
            // Record a tombstone even if a prior acquisition acknowledgement was lost.
            try (var statement = connection.prepareStatement(
                    "INSERT INTO managed_source_retained_snapshot_pins "
                    + "(catalog_name,catalog_incarnation,tenant_id,table_id,published_version,fingerprint,"
                    + "owner_namespace,owner_generation,owner_attempt,released_at) "
                    + "VALUES (?,?,?,?,?,?,?,?,?,CURRENT_TIMESTAMP) "
                    + "ON CONFLICT DO NOTHING")) {
                bindRetention(statement, accepted, owner);
                statement.executeUpdate();
            }
            try (var statement = connection.prepareStatement(
                    "UPDATE managed_source_retained_snapshot_pins SET released_at=CURRENT_TIMESTAMP WHERE "
                    + predicate + " AND released_at IS NULL")) {
                bindRetention(statement, accepted, owner);
                statement.executeUpdate();
            }
        } else {
            try (var statement = connection.prepareStatement(
                    "SELECT 1 FROM managed_source_retained_snapshot_pins WHERE "
                    + predicate + " AND released_at IS NULL")) {
                bindRetention(statement, accepted, owner);
                try (var result = statement.executeQuery()) {
                    if (!result.next()) throw new IllegalStateException("Retained source owner has no active pin");
                }
            }
        }
    }

    private static void bindRetention(PreparedStatement statement, SourceSnapshot snapshot,
            SnapshotPinOwner owner) throws SQLException {
        statement.setString(1, snapshot.reference().deployment().catalog());
        statement.setString(2, snapshot.reference().deployment().incarnation());
        statement.setString(3, snapshot.table().key().tenant());
        statement.setString(4, snapshot.table().tableId());
        statement.setLong(5, snapshot.table().version());
        statement.setString(6, snapshot.reference().membershipId());
        statement.setString(7, owner.indexId());
        statement.setInt(8, owner.generation());
        statement.setString(9, owner.attemptId());
    }

}
