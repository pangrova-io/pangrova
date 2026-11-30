package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.NativeWriteFinalization;
import org.pangrova.connector.api.enums.NativeWriteCommitOutcome;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Objects;

/**
 * Exact committed INSERT evidence over the caller's already fenced transaction.
 * A generic committed write proves publication and accepted row delta, not semantic content identity.
 */
public final class JdbcAcceptedSourceWriteProof {
    private JdbcAcceptedSourceWriteProof() {}

    public record Expectation(SourceCatalogDeployment deployment, SourceTableKey key, String tableId,
            String executionId, String commitFingerprint, long baseVersion) {
        public Expectation {
            Objects.requireNonNull(deployment);
            Objects.requireNonNull(key);
            if (tableId == null || tableId.isBlank() || executionId == null || executionId.isBlank()
                    || !Sha256Digests.isSha256Hex(commitFingerprint) || baseVersion < 0) {
                throw new IllegalArgumentException("Invalid accepted source write expectation");
            }
        }
    }

    public record CurrentBase(String tableId, long version, String datasetUri, long generation) {}

    public record Proof(long rowsWritten, AcceptedSourceSnapshot publication) {
        public Proof {
            if (rowsWritten < 0) throw new IllegalArgumentException("Negative accepted INSERT row delta");
            Objects.requireNonNull(publication);
        }
    }

    /** Locks the current exact target and returns the connector-owned numeric base, never parses opaque tokens. */
    public static CurrentBase captureCurrentBase(Connection connection, SourceCatalogDeployment deployment,
            SourceTableKey key, String expectedTableId) throws SQLException {
        requireTransaction(connection);
        requireDeployment(connection, deployment, key);
        try (var statement = connection.prepareStatement("SELECT table_id,visible_version,dataset_uri,generation "
                + "FROM managed_source_heads WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? "
                + "AND schema_name=? AND table_name=? FOR SHARE")) {
            bindTable(statement, deployment, key);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !expectedTableId.equals(result.getString("table_id"))) {
                    throw new IllegalStateException("Managed source target incarnation is no longer visible");
                }
                var base = new CurrentBase(expectedTableId, result.getLong("visible_version"),
                        result.getString("dataset_uri"), result.getLong("generation"));
                JdbcSourceNamespace.requireCurrent(connection, deployment, base.datasetUri());
                return base;
            }
        }
    }

    /** Locks the exact committed redo and the matching accepted publication. Never publishes or mutates data. */
    public static Proof requireCommitted(Connection connection, Expectation expected) throws SQLException {
        requireTransaction(connection);
        var intent = JdbcWriteCommitJournal.lockIntent(connection, expected.executionId());
        if (intent.state() != WriteCommitState.COMMITTED || !"INSERT".equals(intent.writeMode())
                || !intent.queryId().equals(expected.executionId())
                || !intent.catalogName().equals(expected.deployment().catalog())
                || !intent.tenantId().equals(expected.key().tenant())
                || !intent.tableName().equals(expected.key().table().toString())
                || !intent.commitFingerprint().equals(expected.commitFingerprint())
                || intent.baseSnapshotId() != expected.baseVersion()
                || intent.ownerId() == null || intent.executionFencingToken() <= 0
                || intent.fragments().isEmpty() || intent.publication() == null || intent.cdcSource() != null) {
            throw new IllegalStateException("Expected exact committed managed INSERT redo is absent");
        }
        var current = captureCurrentBase(connection, expected.deployment(), expected.key(), expected.tableId());
        long publishedVersion = Math.addExact(expected.baseVersion(), 1);
        AcceptedSourceSnapshot publication;
        long publishedRows;
        String inheritedMembership;
        try (var statement = connection.prepareStatement("SELECT * FROM managed_source_publications "
                + "WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND schema_name=? AND table_name=? "
                + "AND table_id=? AND fingerprint=? AND execution_id=? AND state='ACCEPTED' FOR SHARE")) {
            bindTable(statement, expected.deployment(), expected.key());
            statement.setString(6, expected.tableId());
            statement.setString(7, expected.commitFingerprint());
            statement.setString(8, expected.executionId());
            try (var result = statement.executeQuery()) {
                if (!result.next() || result.getLong("base_version") != expected.baseVersion()
                        || result.getLong("published_version") != publishedVersion
                        || result.getLong("generation") != current.generation()
                        || !current.datasetUri().equals(result.getString("dataset_uri"))
                        || current.version() < publishedVersion
                        || result.getLong("catalog_revision") != expected.deployment().revision()) {
                    throw new IllegalStateException("Exact accepted managed INSERT publication is absent");
                }
                publication = new AcceptedSourceSnapshot(expected.deployment(), expected.key().tenant(),
                        expected.tableId(), current.generation(), current.datasetUri(), publishedVersion,
                        result.getString("manifest_relative_path"), result.getBytes("manifest_sha256"),
                        result.getBytes("schema_sha256"), result.getLong("manifest_size"),
                        result.getString("naming_scheme"), expected.commitFingerprint(),
                        result.getLong("catalog_revision"),
                        java.util.Objects.toString(result.getString("exact_revision_scope_sha256"), ""));
                publishedRows = result.getLong("row_count");
                inheritedMembership = result.getString("inherited_membership");
            }
        }
        JdbcSourceNamespace.requireCurrentScope(connection, expected.deployment(), publication.datasetUri(),
                publication.exactRevisionScopeSha256());
        if (!intent.publication().equals(new NativeWriteFinalization(NativeWriteCommitOutcome.COMMITTED,
                publication.version(), publication.manifestSha256()))) {
            throw new IllegalStateException("Accepted publication differs from immutable redo evidence");
        }
        long baseRows = baseRows(connection, expected, current, inheritedMembership);
        return new Proof(Math.subtractExact(publishedRows, baseRows), publication);
    }

    private static long baseRows(Connection connection, Expectation expected, CurrentBase current,
            String inheritedMembership) throws SQLException {
        if (expected.baseVersion() == 0) {
            if (inheritedMembership != null) throw new IllegalStateException("Empty source base inherits membership");
            return 0;
        }
        try (var statement = connection.prepareStatement("SELECT row_count,fingerprint,dataset_uri,generation "
                + "FROM managed_source_publications WHERE catalog_name=? AND catalog_incarnation=? AND tenant_id=? "
                + "AND schema_name=? AND table_name=? AND table_id=? AND published_version=? "
                + "AND state='ACCEPTED' FOR SHARE")) {
            bindTable(statement, expected.deployment(), expected.key());
            statement.setString(6, expected.tableId());
            statement.setLong(7, expected.baseVersion());
            try (var result = statement.executeQuery()) {
                if (!result.next() || !result.getString("fingerprint").equals(inheritedMembership)
                        || !current.datasetUri().equals(result.getString("dataset_uri"))
                        || current.generation() != result.getLong("generation")) {
                    throw new IllegalStateException("Accepted INSERT has no exact inherited base");
                }
                return result.getLong("row_count");
            }
        }
    }

    private static void requireDeployment(Connection connection, SourceCatalogDeployment deployment, SourceTableKey key)
            throws SQLException {
        try (var statement = connection.prepareStatement("SELECT incarnation_id,revision,state,"
                + "(allowed_tenants IS NULL OR allowed_tenants='[]'::jsonb OR allowed_tenants ?? ?) AS allowed "
                + "FROM catalog_definitions WHERE name=? AND provider='lance' FOR SHARE")) {
            statement.setString(1, key.tenant());
            statement.setString(2, deployment.catalog());
            try (var result = statement.executeQuery()) {
                if (!result.next() || !deployment.incarnation().equals(result.getString("incarnation_id"))
                        || deployment.revision() != result.getLong("revision")
                        || !"ACTIVE".equals(result.getString("state")) || !result.getBoolean("allowed")) {
                    throw new SecurityException("Managed Lance catalog deployment is not current");
                }
            }
        }
    }

    private static void bindTable(PreparedStatement statement, SourceCatalogDeployment deployment, SourceTableKey key)
            throws SQLException {
        statement.setString(1, deployment.catalog());
        statement.setString(2, deployment.incarnation());
        statement.setString(3, key.tenant());
        statement.setString(4, key.table().schema());
        statement.setString(5, key.table().table());
    }

    private static void requireTransaction(Connection connection) throws SQLException {
        if (connection.getAutoCommit()) throw new IllegalArgumentException("Source evidence needs a transaction");
    }
}
