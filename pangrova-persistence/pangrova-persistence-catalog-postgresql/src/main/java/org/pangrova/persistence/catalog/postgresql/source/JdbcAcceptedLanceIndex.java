package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionFinalJoin;
import org.pangrova.protocol.catalog.LanceCompactionIndexCandidate;
import org.pangrova.protocol.catalog.LanceOfficialIndexEvidence;
import org.pangrova.protocol.catalog.LanceScalarIndexEvidence;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

/** Existing accepted mutation evidence, selected inside the caller's fenced catalog transaction. */
final class JdbcAcceptedLanceIndex {
    private static final int MAX_ROSTER_CHARS = LanceCompactionIndexCandidate.MAX_FILES * 2048;
    private static final int CATALOG_PARAMETER = 11;
    private static final int INCARNATION_PARAMETER = 12;
    private static final int ORIGIN_REVISION_PARAMETER = 13;
    private static final int GENERATION_PARAMETER = 14;
    private static final int MANIFEST_PATH_PARAMETER = 15;
    private static final int MANIFEST_DIGEST_PARAMETER = 17;
    private static final int SCHEMA_DIGEST_PARAMETER = 18;
    private final int fieldId;
    private final String field;
    private final byte[] request;
    private final byte[] observation;

    private JdbcAcceptedLanceIndex(int fieldId, String field, byte[] request, byte[] observation) {
        this.fieldId = fieldId;
        this.field = field;
        this.request = request;
        this.observation = observation;
    }

    int fieldId() { return fieldId; }

    boolean isResidual() { return LanceScalarIndexEvidence.isResidualObservation(observation); }

    LanceScalarIndexEvidence.AcceptedCoverage coverage(AcceptedSourceSnapshot source, boolean residual) {
        return residual
                ? LanceScalarIndexEvidence.acceptedResidualCoverage(source, fieldId, field, request, observation)
                : LanceScalarIndexEvidence.acceptedCompleteCoverage(source, fieldId, field, request, observation);
    }

    java.util.List<CatalogObjectMembership.ExactReceipt> officialMembers(AcceptedSourceSnapshot source) {
        return LanceOfficialIndexEvidence.acceptedOriginalMembers(source, fieldId, field, request, observation);
    }

    void requireOfficialRetention(AcceptedSourceSnapshot current, AcceptedSourceSnapshot parent,
            AcceptedSourceClosure closure, java.util.List<CatalogObjectMembership.ExactReceipt> originals) {
        LanceOfficialIndexEvidence.requireAcceptedRetainedMembers(current, parent, closure, fieldId, field,
                request, observation, originals);
    }

    /** A rewrite picks the one observed field of the original publication, never a user-supplied index name. */
    static Optional<JdbcAcceptedLanceIndex> find(Connection connection, SourceTableKey key,
            AcceptedSourceSnapshot source, Optional<String> field, String operation) throws SQLException {
        boolean oss = source.datasetUri().startsWith("oss://");
        if (!source.tenant().equals(key.tenant()) || !(source.datasetUri().startsWith("s3://")
                || (oss && operation.equals("CREATE_SCALAR_INDEX")
                    && source.acceptedOriginRevision() == source.deployment().revision()
                    && !source.exactRevisionScopeSha256().isEmpty()))) {
            throw new IllegalArgumentException("Observed Lance index requires its original qualified publication");
        }
        try (var statement = connection.prepareStatement("""
                SELECT i.field_id,i.source_name,m.index_observation_request,m.index_observation_response
                FROM managed_source_mutation_intents i
                JOIN managed_source_mutation_preparations m USING(execution_id)
                JOIN managed_source_publications p ON p.fingerprint=m.fingerprint AND p.execution_id=i.execution_id
                WHERE p.fingerprint=? AND p.state='ACCEPTED' AND i.operation=?
                  AND i.tenant_id=? AND i.schema_name=? AND i.table_name=?
                  AND i.source_name=COALESCE(?, i.source_name)
                  AND i.table_id=? AND i.target_version=? AND m.index_observation_response IS NOT NULL
                  AND p.dataset_uri=? AND p.exact_revision_scope_sha256=?
                  AND p.catalog_name=? AND p.catalog_incarnation=? AND p.catalog_revision=?
                  AND p.generation=? AND p.manifest_relative_path=? AND p.manifest_size=?
                  AND p.manifest_sha256=? AND p.schema_sha256=?
                  AND (p.dataset_uri LIKE 's3://%' OR oss_lance_observed_btree(p))
                """)) {
            statement.setString(1, source.membershipId());
            statement.setString(2, operation);
            statement.setString(3, key.tenant());
            statement.setString(4, key.table().schema());
            statement.setString(5, key.table().table());
            statement.setString(6, field.orElse(null));
            statement.setString(7, source.tableId());
            statement.setLong(8, source.version());
            statement.setString(9, source.datasetUri());
            statement.setString(10, source.exactRevisionScopeSha256());
            statement.setString(CATALOG_PARAMETER, source.deployment().catalog());
            statement.setString(INCARNATION_PARAMETER, source.deployment().incarnation());
            statement.setLong(ORIGIN_REVISION_PARAMETER, source.acceptedOriginRevision());
            statement.setLong(GENERATION_PARAMETER, source.generation());
            statement.setString(MANIFEST_PATH_PARAMETER, source.manifestRelativePath());
            statement.setLong(16, source.manifestSize());
            statement.setBytes(MANIFEST_DIGEST_PARAMETER, source.manifestSha256());
            statement.setBytes(SCHEMA_DIGEST_PARAMETER, source.schemaSha256());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                int id = rows.getInt(1);
                if (rows.wasNull() || id < 0) throw new IllegalStateException("Invalid original observed index field");
                var original = new JdbcAcceptedLanceIndex(id, rows.getString(2), rows.getBytes(3), rows.getBytes(4));
                if (rows.next()) throw new IllegalStateException("Ambiguous original observed index publication");
                return Optional.of(original);
            }
        }
    }

    /** One full-coverage BTree remap of a directly observed CREATE, tied to the accepted maintenance seal. */
    static Optional<Integer> selectRemappedField(Connection connection, SourceTableKey key,
            AcceptedSourceSnapshot source, String field) throws SQLException {
        return remapped(connection, key, source, Optional.of(field))
                .map(LanceScalarIndexEvidence.AcceptedCoverage::fieldId);
    }

    static Optional<LanceScalarIndexEvidence.AcceptedCoverage> completeBtree(Connection connection,
            SourceTableKey key, AcceptedSourceSnapshot source) throws SQLException {
        var direct = find(connection, key, source, Optional.empty(), "CREATE_SCALAR_INDEX");
        if (direct.isPresent()) return Optional.of(direct.orElseThrow().coverage(source, false));
        return remapped(connection, key, source, Optional.empty());
    }

    private static Optional<LanceScalarIndexEvidence.AcceptedCoverage> remapped(Connection connection,
            SourceTableKey key, AcceptedSourceSnapshot source, Optional<String> field) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT o.lance_maintenance_index_roster::text AS roster,i.field_id,
                       r.details->>'lance_compaction_index_members_sha256' AS members_sha256
                FROM managed_source_publications p
                JOIN table_control_maintenance_run r ON r.run_id::text=p.execution_id
                JOIN iceberg_object_owners o ON o.fingerprint=p.fingerprint
                JOIN managed_source_publications b ON b.fingerprint=p.inherited_membership
                JOIN managed_source_mutation_intents i ON i.execution_id=b.execution_id
                WHERE p.fingerprint=? AND p.tenant_id=? AND p.schema_name=? AND p.table_name=?
                    AND p.table_id=? AND p.published_version=? AND p.exact_revision_scope_sha256=?
                    AND i.source_name=COALESCE(?,i.source_name) AND p.catalog_name=? AND p.catalog_incarnation=?
                    AND p.catalog_revision=? AND p.dataset_uri=? AND p.generation=? AND p.manifest_sha256=?
                    AND p.manifest_relative_path=? AND p.manifest_size=? AND p.schema_sha256=?
                    AND ordinary_remapped_btree_parent(p)
                """)) {
            int index = 1;
            statement.setString(index++, source.membershipId());
            statement.setString(index++, key.tenant());
            statement.setString(index++, key.table().schema());
            statement.setString(index++, key.table().table());
            statement.setString(index++, source.tableId());
            statement.setLong(index++, source.version());
            statement.setString(index++, source.exactRevisionScopeSha256());
            statement.setString(index++, field.orElse(null));
            statement.setString(index++, source.deployment().catalog());
            statement.setString(index++, source.deployment().incarnation());
            statement.setLong(index++, source.acceptedOriginRevision());
            statement.setString(index++, source.datasetUri());
            statement.setLong(index++, source.generation());
            statement.setBytes(index++, source.manifestSha256());
            statement.setString(index++, source.manifestRelativePath());
            statement.setLong(index++, source.manifestSize());
            statement.setBytes(index, source.schemaSha256());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                var roster = decodeRemappedRoster(rows.getString("roster"));
                var membersSha256 = rows.getString("members_sha256");
                int fieldId = rows.getInt("field_id");
                if (rows.wasNull() || fieldId != roster.fieldId() || rows.next()) {
                    throw new IllegalStateException("Ambiguous accepted Lance successor index");
                }
                var required = roster.members().stream()
                        .map(member -> new CatalogObjectMembership.Required(member.uri(), member.bytes())).toList();
                var retained = JdbcSourceExactClosures.selectAcceptedMembers(connection, source, required);
                if (!Sha256Digests.equalSha256(membersSha256, retained.selectedMembershipSha256())) {
                    throw new IllegalStateException("Accepted Lance successor members differ from the sealed digest");
                }
                return Optional.of(LanceScalarIndexEvidence.acceptedRemappedCoverage(
                        source, roster, retained.receipts(), membersSha256));
            }
        }
    }

    private static LanceCompactionFinalJoin.RemappedIndex decodeRemappedRoster(String stored) {
        if (stored == null || stored.length() > MAX_ROSTER_CHARS) {
            throw new IllegalStateException("Accepted Lance successor roster exceeds its bound");
        }
        try {
            return CompactionStageFrames.read(CanonicalJsonMapper.readTree(stored),
                    LanceCompactionFinalJoin.RemappedIndex.class);
        } catch (IOException failure) {
            throw new IllegalStateException("Accepted Lance successor roster is malformed", failure);
        }
    }

}
