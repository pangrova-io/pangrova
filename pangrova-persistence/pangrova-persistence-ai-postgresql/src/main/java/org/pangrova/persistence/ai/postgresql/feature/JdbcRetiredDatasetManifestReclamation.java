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
