package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

import java.sql.Connection;
import java.sql.SQLException;

/** Exact original initialization metadata, not generic accepted source or public read qualification. */
final class JdbcRealtimeEventAcceptedSource {
    private JdbcRealtimeEventAcceptedSource() {}

    static void require(Connection connection, SourceCatalogDeployment deployment,
            AcceptedSourceSnapshot reference) throws SQLException {
        if (reference.version() == 1) {
            requireRoute(connection, deployment, reference);
            JdbcLanceOrdinaryFinalSlots.sealedTransaction(connection, reference);
            requireEmptyClosure(connection, reference);
        } else {
            requireInitialized(connection, deployment, reference);
        }
    }

    private static void requireRoute(Connection connection, SourceCatalogDeployment deployment,
            AcceptedSourceSnapshot reference) throws SQLException {
        if (!deployment.equals(reference.deployment()) || reference.exactRevisionScopeSha256().isEmpty()) {
            throw new IllegalArgumentException("Realtime source differs from its original exact deployment");
        }
        var route = JdbcSourceNamespace.projectOrdinaryWriteLocation(connection, deployment,
                reference.tenant(), reference.datasetUri());
        if (!reference.exactRevisionScopeSha256().equals(route.revisionScopeSha256())) {
            throw new IllegalStateException("Realtime source differs from its original exact provider");
        }
    }

    private static void requireEmptyClosure(Connection connection, AcceptedSourceSnapshot reference)
            throws SQLException {
        if (JdbcSourceExactClosures.accepted(connection, reference).orElseThrow().dataObjects() != 0) {
            throw new IllegalStateException("Realtime initialization must retain its empty original source closure");
        }
    }

    /** Original independent two-slot observation and accepted head metadata are both retained. */
    static SourceTableKey requireInitialized(Connection connection, SourceCatalogDeployment deployment,
            AcceptedSourceSnapshot reference) throws SQLException {
        return initialized(connection, deployment, reference).key();
    }

    record Initialized(SourceTableKey key, ExactReceipt transaction) {}

    static Initialized initialized(Connection connection, SourceCatalogDeployment deployment,
            AcceptedSourceSnapshot reference) throws SQLException {
        if (reference.version() != 2) {
            throw new IllegalArgumentException("Original realtime initialized source requires v2");
        }
        requireRoute(connection, deployment, reference);
        requireEmptyClosure(connection, reference);
        try (var query = connection.prepareStatement("""
                SELECT i.schema_name,i.table_name,m.transaction_relative_path,m.transaction_provider,
                    m.transaction_scope_sha256,m.transaction_object_key,m.transaction_version_id,
                    m.transaction_size,m.transaction_sha256
                FROM managed_source_publications p
                JOIN managed_source_mutation_preparations m USING(fingerprint)
                JOIN managed_source_mutation_intents i ON i.execution_id=m.execution_id
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN managed_source_prepare_invocations issued ON issued.invocation_id=m.invocation_id
                JOIN managed_source_prepare_invocations observed
                  ON observed.invocation_id=m.index_observation_invocation_id
                WHERE p.fingerprint=? AND p.state='ACCEPTED' AND p.base_version=1 AND p.published_version=2
                  AND p.row_count=0 AND s.data_count=0 AND i.operation='INITIALIZE_REALTIME_EVENT'
                  AND s.invocation_id=issued.invocation_id AND issued.state='DRAINED'
                  AND issued.response_sha256=m.response_sha256 AND issued.fingerprint=p.fingerprint
                  AND m.index_observation_response IS NOT NULL AND s.response_sha256=m.response_sha256
                  AND s.candidate_observation_sha256=sha256(m.index_observation_response)
                  AND observed.state='DRAINED' AND observed.response_sha256=s.candidate_observation_sha256
                  AND observed.fingerprint=p.fingerprint
                  AND (SELECT count(*) FROM managed_source_mutation_outputs w
                      WHERE w.fingerprint=p.fingerprint AND w.state='VERIFIED')=2
                  AND EXISTS(SELECT 1 FROM managed_source_mutation_outputs w
                      JOIN managed_source_exact_closure_receipts r ON r.fingerprint=w.fingerprint
                      WHERE w.fingerprint=p.fingerprint AND w.kind='MANIFEST' AND w.state='VERIFIED'
                        AND r.relative_path=w.relative_path AND r.provider=w.provider
                        AND r.scope_sha256=w.scope_sha256 AND r.object_key=w.object_key
                        AND r.version_id=w.version_id AND r.size_bytes=w.bytes AND r.content_sha256=w.sha256)
                  AND EXISTS(SELECT 1 FROM managed_source_mutation_outputs w
                      WHERE w.fingerprint=p.fingerprint AND w.kind='TRANSACTION' AND w.state='VERIFIED'
                        AND m.transaction_relative_path=w.relative_path AND m.transaction_provider=w.provider
                        AND m.transaction_scope_sha256=w.scope_sha256 AND m.transaction_object_key=w.object_key
                        AND m.transaction_version_id=w.version_id AND m.transaction_size=w.bytes
                        AND m.transaction_sha256=w.sha256)
                FOR SHARE OF p,m,i,s,issued,observed
                """)) {
            query.setString(1, reference.membershipId());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("No original accepted MemWAL initialization");
                var key = new SourceTableKey(reference.tenant(), new SchemaTableName(
                        row.getString("schema_name"), row.getString("table_name")));
                var revision = new ExactObjectRevision(StorageType.valueOf(row.getString("transaction_provider")),
                        row.getString("transaction_scope_sha256"), row.getString("transaction_object_key"),
                        row.getString("transaction_version_id"), row.getLong("transaction_size"));
                var transaction = new ExactReceipt(reference.datasetUri() + "/"
                        + row.getString("transaction_relative_path"), revision, row.getString("transaction_sha256"));
                if (row.next()) throw new IllegalStateException("Ambiguous original MemWAL initialization");
                return new Initialized(key, transaction);
            }
        }
    }
}
