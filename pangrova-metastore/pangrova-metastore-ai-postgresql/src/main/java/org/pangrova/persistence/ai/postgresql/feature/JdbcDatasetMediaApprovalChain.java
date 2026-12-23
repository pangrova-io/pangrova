package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Original recursive retained media authority, shared by reads, publication and positive reviews. */
final class JdbcDatasetMediaApprovalChain {
    private JdbcDatasetMediaApprovalChain() {}

    static boolean hasDerivation(Connection connection, Key key) throws SQLException {
        // Avoid loading large definitions or locking unrelated ordinary Dataset reads.
        try (var derived = connection.prepareStatement("""
                SELECT jsonb_exists(definition_json,'external_media_derivation') FROM training_dataset_versions
                WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND dataset_name=? AND version=?
                """)) {
            JdbcTrainingDatasetLifecycleStore.bindKey(derived, key, 1);
            try (var rows = derived.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Original Dataset definition is missing");
                return rows.getBoolean(1);
            }
        }
    }

    static void requireSupportedDelivery(Connection connection, Key key) throws SQLException {
        try (var check = connection.prepareStatement("""
                SELECT jsonb_exists(definition_json->'external_media_derivation','outputDeclaration')
                FROM training_dataset_versions
                WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND dataset_name=? AND version=?
                """)) {
            JdbcTrainingDatasetLifecycleStore.bindKey(check, key, 1);
            try (var rows = check.executeQuery()) {
                if (!rows.next() || rows.getBoolean(1)) {
                    throw new org.pangrova.security.api.exception.AuthorizationDeniedException(
                            "Paged derived Dataset delivery requires its current original Stage ancestry"
                                    + " qualification");
                }
            }
        }
    }

    /**
     * Call with the target's existing lock held. Lock its bounded data ancestry in canonical
     * order, before acquiring the underlying object custody fences. Use a separate statement
     * to check availability afterwards, so a committed withdrawal while waiting is visible.
     * The audit predecessor is deliberately not data ancestry.
     */
    static void lockRows(Connection connection, Key key) throws SQLException {
        try (var locks = connection.prepareStatement("""
                WITH RECURSIVE lineage(catalog_name,schema_name,dataset_name,version,depth) AS (
                    SELECT ?::text,?::text,?::text,?::bigint,0
                    UNION ALL
                    SELECT recipe.original->>'catalog',recipe.original->>'schema',recipe.original->>'dataset',
                           (recipe.original->>'version')::bigint,lineage.depth+1
                    FROM lineage
                    JOIN training_dataset_versions v
                        ON (v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version)
                         = (?,lineage.catalog_name,lineage.schema_name,lineage.dataset_name,lineage.version)
                    CROSS JOIN LATERAL (SELECT v.definition_json->'external_media_derivation'->'original'
                                        AS original) recipe
                    WHERE recipe.original IS NOT NULL AND lineage.depth < 16
                )
                SELECT l.version FROM lineage
                JOIN training_dataset_lifecycle l
                    ON (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
                     = (?,lineage.catalog_name,lineage.schema_name,lineage.dataset_name,lineage.version)
                JOIN training_dataset_external_media_roots r
                    ON (r.tenant_id,r.catalog_name,r.schema_name,r.dataset_name,r.version)
                     = (l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
                ORDER BY l.catalog_name,l.schema_name,l.dataset_name,l.version
                FOR SHARE OF l,r
                """)) {
            locks.setString(1, key.id().catalogName());
            locks.setString(2, key.id().schemaName());
            locks.setString(3, key.id().datasetName());
            locks.setLong(4, key.version());
            locks.setString(5, key.id().tenantId());
            locks.setString(6, key.id().tenantId());
            try (var rows = locks.executeQuery()) {
                while (rows.next()) {
                    // Exhaust the bounded lock roster before evaluating the current approval snapshot.
                }
            }
        }
    }

    static boolean available(Connection connection, Key key, String manifest, Instant now) throws SQLException {
        try (var check = connection.prepareStatement(
                "SELECT dataset_external_media_approval_chain_available(?,?,?,?,?,?,?)")) {
            int i = JdbcTrainingDatasetLifecycleStore.bindKey(check, key, 1);
            check.setString(i++, manifest);
            setInstant(check, i, now);
            try (var rows = check.executeQuery()) {
                return rows.next() && rows.getBoolean(1);
            }
        }
    }
}
