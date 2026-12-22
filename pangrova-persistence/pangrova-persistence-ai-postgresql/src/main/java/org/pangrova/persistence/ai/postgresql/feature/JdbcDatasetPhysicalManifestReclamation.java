package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.DatasetPhysicalManifest;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Private intake GC, never an authority for retiring or releasing a readable Dataset. */
final class JdbcDatasetPhysicalManifestReclamation {
    private JdbcDatasetPhysicalManifestReclamation() {}

    static void discard(Connection connection, JdbcDatasetPhysicalManifestIntakes.Claim claim) throws SQLException {
        try (var mark = connection.prepareStatement("UPDATE dataset_physical_manifest_intakes SET reclaiming=TRUE"
                + WHERE_KEY + " AND build_id=? AND lease_until=? AND NOT reclaiming")) {
            int index = bindKey(mark, claim.key(), 1);
            mark.setString(index++, claim.buildId());
            setInstant(mark, index, claim.leaseUntil());
            if (mark.executeUpdate() == 0) return;
        }
        drainStep(connection, claim.buildId());
    }

    /** Each visited build advances at most one bounded descriptor range and one prepared page. */
    static int reclaimExpired(Connection connection, int limit, Instant now) throws SQLException {
        var builds = new ArrayList<String>(limit);
        try (var select = connection.prepareStatement("""
                SELECT build_id FROM dataset_physical_manifest_intakes
                WHERE reclaiming OR lease_until<=?
                ORDER BY reclaim_steps,lease_until,build_id LIMIT ? FOR UPDATE SKIP LOCKED
                """)) {
            setInstant(select, 1, now);
            select.setInt(2, limit);
            try (var rows = select.executeQuery()) {
                while (rows.next()) builds.add(rows.getString(1));
            }
        }
        try (var mark = connection.prepareStatement(
                "UPDATE dataset_physical_manifest_intakes SET reclaiming=TRUE WHERE build_id=?")) {
            for (String build : builds) {
                mark.setString(1, build);
                if (mark.executeUpdate() != 1) {
                    throw new IllegalStateException("Physical Dataset reclaim lost its selected intake");
                }
                drainStep(connection, build);
            }
        }
        return builds.size();
    }

    private static void drainStep(Connection connection, String build) throws SQLException {
        deleteMemberRange(connection, build);
        deletePreparedPage(connection, build);
        if (remaining(connection, build)) {
            try (var update = connection.prepareStatement("""
                    UPDATE dataset_physical_manifest_intakes SET reclaim_steps=reclaim_steps+1
                    WHERE build_id=? AND reclaiming
                    """)) {
                update.setString(1, build);
                if (update.executeUpdate() != 1) {
                    throw new IllegalStateException("Physical Dataset reclaim lost its terminal intake");
                }
            }
            return;
        }
        // The SQL guard proves both child inventories are empty. The remaining unpublished root,
        // if any, is removed by the existing exact-intake trigger, not by a full-payload cascade.
        try (var delete = connection.prepareStatement("""
                DELETE FROM dataset_physical_manifest_intakes WHERE build_id=? AND reclaiming
                """)) {
            delete.setString(1, build);
            if (delete.executeUpdate() != 1) {
                throw new IllegalStateException("Physical Dataset reclaim lost its drained intake");
            }
        }
    }

    private static void deleteMemberRange(Connection connection, String build) throws SQLException {
        var window = new DatasetPhysicalPageWindow("",
                DatasetPhysicalManifest.MAX_PAGE_MEMBERS, DatasetPhysicalManifest.MAX_PAGE_BYTES);
        try (var select = connection.prepareStatement("""
                SELECT member_id,retained_bytes FROM dataset_physical_manifest_intake_members
                WHERE build_id=? ORDER BY member_id LIMIT ?
                """)) {
            select.setString(1, build);
            select.setInt(2, DatasetPhysicalManifest.MAX_PAGE_MEMBERS);
            try (var rows = select.executeQuery()) {
                while (rows.next()) {
                    if (!window.accept(rows.getString(1), rows.getLong(2))) break;
                }
            }
        }
        var bounds = window.bounds();
        if (bounds.memberCount() == 0) return;
        try (var delete = connection.prepareStatement("""
                DELETE FROM dataset_physical_manifest_intake_members WHERE build_id=? AND member_id<=?
                """)) {
            delete.setString(1, build);
            delete.setString(2, bounds.lastMemberId());
            if (delete.executeUpdate() != bounds.memberCount()) {
                throw new IllegalStateException("Physical Dataset reclaim member range differs");
            }
        }
    }

    private static void deletePreparedPage(Connection connection, String build) throws SQLException {
        try (var delete = connection.prepareStatement("""
                DELETE FROM dataset_physical_split_pages p USING (
                    SELECT m.tenant_id,m.catalog_name,m.schema_name,m.dataset_name,m.version,m.plan_sha256,p.ordinal
                    FROM dataset_physical_split_manifests m JOIN dataset_physical_split_pages p USING
                        (tenant_id,catalog_name,schema_name,dataset_name,version,plan_sha256)
                    WHERE m.publication_state='PREPARING' AND m.intake_build_id=?
                    ORDER BY p.ordinal LIMIT 1
                ) selected WHERE
                    (p.tenant_id,p.catalog_name,p.schema_name,p.dataset_name,p.version,p.plan_sha256,p.ordinal)=
                    (selected.tenant_id,selected.catalog_name,selected.schema_name,selected.dataset_name,
                        selected.version,selected.plan_sha256,selected.ordinal)
                """)) {
            delete.setString(1, build);
            if (delete.executeUpdate() > 1) {
                throw new IllegalStateException("Physical Dataset reclaim selected multiple prepared pages");
            }
        }
    }

    private static boolean remaining(Connection connection, String build) throws SQLException {
        try (var select = connection.prepareStatement("""
                SELECT EXISTS (SELECT 1 FROM dataset_physical_manifest_intake_members WHERE build_id=?)
                    OR EXISTS (
                        SELECT 1 FROM dataset_physical_split_manifests m JOIN dataset_physical_split_pages p USING
                            (tenant_id,catalog_name,schema_name,dataset_name,version,plan_sha256)
                        WHERE m.publication_state='PREPARING' AND m.intake_build_id=?
                    )
                """)) {
            select.setString(1, build);
            select.setString(2, build);
            try (var row = select.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Physical Dataset reclaim inventory unavailable");
                return row.getBoolean(1);
            }
        }
    }
}
