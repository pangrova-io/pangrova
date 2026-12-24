package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.PublishedArrowSchema;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.codec.format.GenerationArtifactReportEvidence;
import org.pangrova.generation.codec.format.TabularOutputCohortContract;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Base64;
import java.util.List;

/** Reopens the saved winner, not an object store listing, a new task, or a synthesized projection. */
final class JdbcTrainingPublishedSchema {
    private JdbcTrainingPublishedSchema() {}

    static PublishedArrowSchema read(Connection connection, Key key, Version version, GenerationManifest manifest)
            throws SQLException {
        if (version.definition().strategy() != TrainingDatasetReadStrategy.MATERIALIZED
                || version.state() != TrainingDatasetState.PUBLISHED || manifest.rowCount() != 0
                || version.published().orElseThrow().rowCount() != 0
                || !version.published().orElseThrow().manifestSha256().equals(manifest.manifestSha256())) {
            throw new IllegalStateException("Arrow schema metadata requires the active empty materialized version");
        }
        var export = version.export().orElseThrow();
        JdbcTrainingReadIndex.requirePublishedIdentity(connection, key, version, export, manifest);
        try (var statement = connection.prepareStatement("""
                SELECT page_id,stage_id,partition_id,attempt_id,fencing_token,owner_epoch,execution_owner_id,
                    execution_owner_incarnation,execution_owner_token,report_sha256,
                    CASE WHEN octet_length(report_bytes)<=? THEN report_bytes END AS report_bytes
                FROM artifact_build_pages WHERE tenant_id=? AND job_id=? AND state='SUCCEEDED'
                    AND page_kind='RELATIONAL_PARTITION' AND partition_id=0
                ORDER BY stage_id ASC LIMIT 1 FOR SHARE
                """)) {
            statement.setInt(1, TabularOutputCohortContract.MAX_PAGE_REPORT_BYTES);
            statement.setString(2, key.id().tenantId());
            statement.setString(3, export.jobId());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalStateException("Empty materialized result lacks its representative winning page");
                }
                var owner = new GenerationExecutionOwner(rows.getString("execution_owner_id"),
                        rows.getString("execution_owner_incarnation"), rows.getLong("execution_owner_token"));
                var identity = new GenerationArtifactReportEvidence.Identity(
                        new GenerationJobKey(key.id().tenantId(), export.jobId()).executionId(),
                        rows.getString("page_id"), export.generation(), manifest.sourceId(), manifest.sourceSnapshot(),
                        rows.getLong("fencing_token"), rows.getLong("owner_epoch"), owner);
                var report = GenerationArtifactReportEvidence.verifyOrderedReport(rows.getBytes("report_bytes"),
                        rows.getString("report_sha256"), identity,
                        Base64.getDecoder().decode(export.storageAuthorityBase64()));
                report.requirePageCoordinates(rows.getInt("stage_id"), rows.getInt("partition_id"),
                        rows.getInt("attempt_id"));
                String logical = version.definition().outputSchemaSha256();
                if (!logical.equals(report.tabularOutputSchemaSha256()) || !logical.equals(
                        manifest.dependencySet().tabularInputs().orElseThrow().outputSchemaSha256())
                        || report.outputs().size() != 1 || report.outputs().get(0).rowCount() != 0) {
                    throw new IllegalStateException("Empty result differs from its published logical schema or page");
                }
                var schema = report.wireSchema().orElseThrow(
                        () -> new IllegalStateException("Original Arrow schema is unavailable for this publication"));
                schema.requireSource(true, version.definition().columns());
                var inputs = manifest.dependencySet().tabularInputs().orElseThrow();
                if (inputs.logicalTypesSha256().isPresent()) {
                    if (!inputs.logicalTypesSha256().orElseThrow().equals(report.tabularOutputLogicalTypesSha256())) {
                        throw new IllegalStateException("Empty result differs from its published VECTOR commitment");
                    }
                    var declared = JdbcDatasetDefinitions.requireLogical(connection, key);
                    schema.requireLogicalTypes(org.pangrova.ai.control.feature.DatasetTabularLogicalSchema.require(
                            version.definition(), declared.schemaJson(), declared.sourceSnapshots(),
                            manifest.dependencySet()));
                } else {
                    if (!report.tabularOutputLogicalTypesSha256().isEmpty()) {
                        throw new IllegalStateException(
                                "Ordinary published result contains unsupported VECTOR evidence");
                    }
                    schema.requireLogicalTypes(List.of());
                }
                return new PublishedArrowSchema("ARROW_IPC_SCHEMA_STREAM_V1",
                        schema.ipcBase64(), schema.sha256(), logical);
            }
        }
    }
}
