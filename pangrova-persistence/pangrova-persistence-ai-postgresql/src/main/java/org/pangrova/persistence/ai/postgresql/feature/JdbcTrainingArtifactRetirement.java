package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;

import java.sql.Connection;
import java.sql.SQLException;

/** Closes the exact domain publication in the caller's source-release transaction. */
final class JdbcTrainingArtifactRetirement {
    private JdbcTrainingArtifactRetirement() {}

    static void retireExactExportManifest(Connection connection, Version version) throws SQLException {
        if (version.export().isEmpty()) {
            return;
        }
        var export = version.export().orElseThrow();
        var source = version.definition().source();
        String tenant = version.definition().key().id().tenantId();
        try (var job = connection.prepareStatement(
                "SELECT state FROM artifact_build_jobs WHERE tenant_id=? AND job_id=? FOR SHARE")) {
            job.setString(1, tenant);
            job.setString(2, export.jobId());
            try (var rows = job.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalStateException("Retiring Training Dataset lost its exact export job");
                }
                if (!rows.getString(1).equals("PUBLISHED")) {
                    return;
                }
            }
        }
        try (var statement = connection.prepareStatement("""
                UPDATE tabular_export_generations SET state='RETIRED'
                WHERE tenant_id=? AND artifact_id=? AND generation=? AND job_id=?
                   AND source_id=? AND source_snapshot=? AND state IN ('ACTIVE','RETIRED')
                """)) {
            statement.setString(1, tenant);
            statement.setString(2, export.artifactId());
            statement.setString(3, export.generation());
            statement.setString(4, export.jobId());
            statement.setString(5, source.id());
            statement.setString(6, source.snapshot());
            JdbcTrainingDatasetLifecycleStore.one(statement, "retire exact tabular export manifest");
        }
    }

}
