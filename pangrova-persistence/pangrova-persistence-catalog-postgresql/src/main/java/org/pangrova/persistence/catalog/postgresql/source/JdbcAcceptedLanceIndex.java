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
        if (!source.tenant().equals(key.tenant()) || !source.datasetUri().startsWith("s3://")) {
            throw new IllegalArgumentException("Observed Lance index requires its original S3 publication");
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
                """)) {
            statement.setString(1, source.membershipId());
            statement.setString(2, operation);
            statement.setString(3, key.tenant());
            statement.setString(4, key.table().schema());
            statement.setString(5, key.table().table());
            statement.setString(6, field.orElse(null));
            statement.setString(7, source.tableId());
            statement.setLong(8, source.version());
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
        try (var statement = connection.prepareStatement("""
                SELECT o.lance_maintenance_index_roster::text AS roster,i.field_id,
                       r.details->>'lance_compaction_index_members_sha256' AS members_sha256
                FROM managed_source_publications p
                JOIN managed_source_exact_closure_seals s ON s.fingerprint=p.fingerprint
                JOIN table_control_maintenance_run r ON r.run_id=CASE
                    WHEN p.execution_id ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
                    THEN p.execution_id::uuid END
                JOIN managed_source_prepare_invocations a ON a.invocation_id=s.invocation_id
                    AND a.fingerprint=p.fingerprint AND a.execution_id=p.execution_id
                JOIN iceberg_object_owners o ON o.fingerprint=p.fingerprint
                    AND o.maintenance_publication_fingerprint=p.fingerprint
                JOIN managed_source_publications b ON b.fingerprint=p.inherited_membership
                    AND b.table_id=p.table_id AND b.tenant_id=p.tenant_id AND b.dataset_uri=p.dataset_uri
                    AND b.catalog_name=p.catalog_name AND b.catalog_incarnation=p.catalog_incarnation
                    AND b.generation=p.generation
                    AND b.published_version=p.base_version AND b.state='ACCEPTED'
                JOIN managed_source_mutation_intents i ON i.execution_id=b.execution_id
                    AND i.table_id=b.table_id AND i.tenant_id=b.tenant_id AND i.target_version=b.published_version
                WHERE p.fingerprint=? AND p.state='ACCEPTED' AND p.tenant_id=? AND p.schema_name=? AND p.table_name=?
                    AND p.table_id=? AND p.published_version=? AND p.exact_revision_scope_sha256=?
                    AND r.state='SUCCEEDED' AND r.details->>'lance_compaction_membership'=p.fingerprint
                    AND r.details->>'lance_compaction_observer_invocation'=a.invocation_id
                    AND a.state='DRAINED' AND a.page_index=2
                    AND a.after_path='_pangrova/maintenance/finalization/observer'
                    AND a.response_sha256=s.response_sha256
                    AND o.maintenance_scope_sha256=p.exact_revision_scope_sha256
                    AND r.details->>'lance_compaction_index_segment'=o.lance_maintenance_index_roster->>'successor'
                    AND r.details->>'lance_compaction_index_field'=i.field_id::text
                    AND o.lance_maintenance_index_roster->>'fieldId'=i.field_id::text
                    AND i.operation='CREATE_SCALAR_INDEX' AND i.source_name=?
                """)) {
            statement.setString(1, source.membershipId());
            statement.setString(2, key.tenant());
            statement.setString(3, key.table().schema());
            statement.setString(4, key.table().table());
            statement.setString(5, source.tableId());
            statement.setLong(6, source.version());
            statement.setString(7, source.exactRevisionScopeSha256());
            statement.setString(8, field);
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
                return Optional.of(fieldId);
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
