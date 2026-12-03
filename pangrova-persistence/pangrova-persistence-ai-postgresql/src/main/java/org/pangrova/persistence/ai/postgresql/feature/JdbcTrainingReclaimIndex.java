package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.codec.format.TabularExportManifestCodec;
import org.pangrova.generation.codec.format.TabularOutputCohortContract;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Optional;

/** Seals the authenticated physical cohort independently of the positive-row read index. */
final class JdbcTrainingReclaimIndex {
    private JdbcTrainingReclaimIndex() { }

    /** The caller holds the lifecycle lock. A failed job has its original receipts and no public manifest. */
    static boolean prepare(Connection connection, Version version, Optional<GenerationManifest> published)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT j.state,j.manifest_sha256,h.manifest_sha256
                FROM artifact_build_jobs j LEFT JOIN training_dataset_reclaim_headers h USING(tenant_id,job_id)
                WHERE j.tenant_id=? AND j.job_id=? FOR SHARE OF j
                """)) {
            bind(query, version);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("Dataset reclaim lost its export job");
                var state = rows.getString(1);
                String jobManifest = rows.getString(2);
                String sealed = rows.getString(3);
                if (!"PUBLISHED".equals(state)) {
                    if (sealed != null || published.isPresent()
                            || !("FAILED".equals(state) || "CANCELLED".equals(state))) {
                        throw new IllegalStateException("Dataset reclaim requires a terminal export job");
                    }
                    return false;
                }
                if (jobManifest == null || published.isPresent()
                        && !jobManifest.equals(published.orElseThrow().manifestSha256())) {
                    throw new IllegalStateException("Dataset reclaim export manifest changed");
                }
                if (sealed != null) {
                    if (!sealed.equals(jobManifest)) throw new IllegalStateException("Dataset reclaim seal changed");
                    return true;
                }
            }
        }
        var manifest = published.orElseThrow(() ->
                new IllegalStateException("Historical Dataset reclaim needs its manifest"));
        JdbcTrainingReadIndex.requirePublishedIdentity(connection, version.definition().key(), version,
                version.export().orElseThrow(), manifest, "RETIRED");
        JdbcTrainingReadIndex.requireCompletePages(connection, version);
        var originals = new ArrayList<GenerationOutput>();
        try (var query = connection.prepareStatement("""
                SELECT * FROM artifact_build_outputs WHERE tenant_id=? AND job_id=? FOR SHARE
                """)) {
            bind(query, version);
            query.setFetchSize(256);
            query.setMaxRows(TabularOutputCohortContract.MAX_MANIFEST_OBJECTS + 1);
            try (var rows = query.executeQuery()) {
                while (rows.next()) originals.add(JdbcTrainingReadIndex.originalOutput(rows));
            }
        }
        if (originals.isEmpty()) throw new IllegalStateException("Historical Dataset has no original output receipts");
        // Previously acknowledged rows remain part of the same historical digest.
        TabularExportManifestCodec.verifyAndOrder(manifest, originals);
        seal(connection, version, manifest);
        return true;
    }

    /** Every original row was locked and verified against this manifest in this transaction. */
    static void seal(Connection connection, Version version, GenerationManifest manifest) throws SQLException {
        try (var header = connection.prepareStatement("""
                SELECT manifest_sha256 FROM training_dataset_reclaim_headers WHERE tenant_id=? AND job_id=?
                """)) {
            bind(header, version);
            try (var rows = header.executeQuery()) {
                if (rows.next()) {
                    if (!manifest.manifestSha256().equals(rows.getString(1))) {
                        throw new IllegalStateException("Dataset reclaim seal differs from its publication");
                    }
                    return;
                }
            }
        }
        try (var members = connection.prepareStatement("""
                INSERT INTO training_dataset_reclaim_members(tenant_id,job_id,page_id,object_id,receipt_sha256)
                SELECT tenant_id,job_id,page_id,object_id,dataset_reclaim_receipt(o)
                FROM artifact_build_outputs o WHERE tenant_id=? AND job_id=?
                    AND page_id=source_object_id AND object_scope='WORK_UNIT'
                """)) {
            bind(members, version);
            if (members.executeLargeUpdate() != manifest.objectCount()) {
                throw new IllegalStateException("Dataset reclaim membership changed during verification");
            }
        }
        try (var header = connection.prepareStatement("""
                INSERT INTO training_dataset_reclaim_headers(tenant_id,job_id,manifest_sha256) VALUES(?,?,?)
                """)) {
            bind(header, version);
            header.setString(3, manifest.manifestSha256());
            header.executeUpdate();
        }
    }

    private static void bind(PreparedStatement statement, Version version) throws SQLException {
        statement.setString(1, version.definition().key().id().tenantId());
        statement.setString(2, version.export().orElseThrow().jobId());
    }
}
