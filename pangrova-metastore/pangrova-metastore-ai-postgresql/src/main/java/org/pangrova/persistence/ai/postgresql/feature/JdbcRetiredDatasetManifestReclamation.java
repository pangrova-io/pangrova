package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.OptionalInt;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;

/** Reclaims only released, reader-drained physical manifests; never mutates source ownership. */
final class JdbcRetiredDatasetManifestReclamation {
    private JdbcRetiredDatasetManifestReclamation() {}

    private record Root(Key key, String planSha256) {}

    /** One committed descriptor page per selected root, including the terminal empty-root step. */
    static int reclaim(Connection connection, int limit) throws SQLException {
        var roots = new ArrayList<Root>(limit);
        try (var select = connection.prepareStatement("""
                SELECT tenant_id,catalog_name,schema_name,dataset_name,version,plan_sha256
                FROM dataset_physical_split_manifests WHERE publication_state='RECLAIMING'
                ORDER BY reclaim_steps,sealed_at,tenant_id,catalog_name,schema_name,dataset_name,version
                LIMIT ? FOR UPDATE SKIP LOCKED
                """)) {
            select.setInt(1, limit);
            try (var rows = select.executeQuery()) {
                while (rows.next()) {
                    var id = new TrainingDatasetId(rows.getString(1), rows.getString(2),
                            rows.getString(3), rows.getString(4));
                    roots.add(new Root(new Key(id, rows.getLong(5)), rows.getString(6)));
                }
            }
        }
        for (var root : roots) drainStep(connection, root);
        return roots.size();
    }

    /** Shares the existing metadata lane; no provider object or verified page is removed. */
    static int reclaimUnprovedMedia(Connection connection, int limit) throws SQLException {
        try (var delete = connection.prepareStatement("""
                WITH owner AS (
                    SELECT l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version
                    FROM training_dataset_lifecycle l
                    WHERE l.state='RETIRED' AND l.external_media_intake_required
                        AND l.media_discarded_declaration_pages<l.media_declared_pages-l.media_proved_pages
                        AND dataset_media_unproved_intake_retired(l.tenant_id,l.catalog_name,l.schema_name,
                            l.dataset_name,l.version)
                        AND EXISTS(SELECT 1 FROM training_dataset_external_media_pages p
                            WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version)
                                =(l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version)
                                AND p.members IS NULL AND p.page_sha256 IS NULL AND p.declaration IS NOT NULL
                                AND NOT EXISTS(SELECT 1 FROM training_dataset_external_media_proof_nodes n
                                    WHERE (n.tenant_id,n.catalog_name,n.schema_name,n.dataset_name,n.version,n.ordinal)
                                        =(p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.ordinal)
                                        AND n.level=0))
                    ORDER BY l.updated_at,l.tenant_id,l.catalog_name,l.schema_name,l.dataset_name,l.version
                    LIMIT 1 FOR UPDATE OF l SKIP LOCKED
                ), victims AS (
                    SELECT p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.ordinal
                    FROM training_dataset_external_media_pages p JOIN owner
                        USING (tenant_id,catalog_name,schema_name,dataset_name,version)
                    WHERE p.members IS NULL AND p.page_sha256 IS NULL AND p.declaration IS NOT NULL
                        AND NOT EXISTS(SELECT 1 FROM training_dataset_external_media_proof_nodes n
                            WHERE (n.tenant_id,n.catalog_name,n.schema_name,n.dataset_name,n.version,n.ordinal)
                                =(p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.ordinal)
                                AND n.level=0)
                    ORDER BY p.ordinal LIMIT ?
                )
                DELETE FROM training_dataset_external_media_pages p USING victims v
                WHERE (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.ordinal)
                    =(v.tenant_id,v.catalog_name,v.schema_name,v.dataset_name,v.version,v.ordinal)
                """)) {
            delete.setInt(1, limit);
            return delete.executeUpdate();
        }
    }

    private static void drainStep(Connection connection, Root root) throws SQLException {
        var ordinal = firstPage(connection, root);
        if (ordinal.isPresent()) {
            try (var delete = connection.prepareStatement("DELETE FROM dataset_physical_split_pages"
                    + WHERE_KEY + " AND plan_sha256=? AND ordinal=?")) {
                int index = bindKey(delete, root.key(), 1);
                delete.setString(index++, root.planSha256());
                delete.setInt(index, ordinal.orElseThrow());
                if (delete.executeUpdate() != 1) {
                    throw new IllegalStateException("Retired physical Dataset lost its exact reclaim page");
                }
            }
        }
        if (firstPage(connection, root).isPresent()) {
            try (var update = connection.prepareStatement("""
                    UPDATE dataset_physical_split_manifests SET reclaim_steps=reclaim_steps+1
                    """ + WHERE_KEY + " AND plan_sha256=? AND publication_state='RECLAIMING'")) {
                update.setString(bindKey(update, root.key(), 1), root.planSha256());
                if (update.executeUpdate() != 1) {
                    throw new IllegalStateException("Retired physical Dataset lost its reclaim progress");
                }
            }
            return;
        }
        try (var delete = connection.prepareStatement("DELETE FROM dataset_physical_split_manifests"
                + WHERE_KEY + " AND plan_sha256=? AND publication_state='RECLAIMING'")) {
            delete.setString(bindKey(delete, root.key(), 1), root.planSha256());
            if (delete.executeUpdate() != 1) {
                throw new IllegalStateException("Retired physical Dataset lost its drained root");
            }
        }
    }

    private static OptionalInt firstPage(Connection connection, Root root) throws SQLException {
        try (var select = connection.prepareStatement("SELECT ordinal FROM dataset_physical_split_pages"
                + WHERE_KEY + " AND plan_sha256=? ORDER BY ordinal LIMIT 1")) {
            select.setString(bindKey(select, root.key(), 1), root.planSha256());
            try (var row = select.executeQuery()) {
                return row.next() ? OptionalInt.of(row.getInt(1)) : OptionalInt.empty();
            }
        }
    }
}
