package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.generation.codec.format.GenerationArtifactReportEvidence;
import org.pangrova.generation.codec.format.TabularOutputCohortContract;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Base64;
import java.util.List;

/** A failed or cancelled export can reclaim only outputs in a successful page's original Worker report. */
final class JdbcDatasetUnpublishedReclaim {
    private final Connection connection;
    private final Version version;
    private String lastPage;
    private List<GenerationOutput> outputs;

    JdbcDatasetUnpublishedReclaim(Connection connection, Version version) {
        this.connection = connection;
        this.version = version;
    }

    void requireOriginal(String page, GenerationOutput persisted) throws SQLException {
        if (!page.equals(lastPage)) {
            outputs = readPage(page);
            lastPage = page;
        }
        var original = outputs.stream().filter(output -> output.objectId().equals(persisted.objectId()))
                .findFirst().orElseThrow(() ->
                        new IllegalStateException("Dataset reclaim lacks its original Worker object"));
        // Historical S3 may have received the typed scope at durable acceptance.
        // OSS must retain the original typed provider observation in the report.
        String authority = version.export().orElseThrow().storageAuthorityBase64();
        TabularOutputCohortContract.requirePersistedRevision(Base64.getDecoder().decode(authority), persisted);
        var admitted = original.exactRevision().isPresent()
                ? original : persisted.exactRevision().map(original::withExactRevision).orElse(original);
        if (!admitted.equals(persisted)) {
            throw new IllegalStateException("Dataset reclaim differs from its original Worker object");
        }
    }

    private List<GenerationOutput> readPage(String page) throws SQLException {
        var export = version.export().orElseThrow();
        String tenant = version.definition().key().id().tenantId();
        try (var query = connection.prepareStatement("""
                SELECT stage_id,partition_id,attempt_id,fencing_token,owner_epoch,execution_owner_id,
                    execution_owner_incarnation,execution_owner_token,report_bytes,report_sha256
                FROM artifact_build_pages WHERE tenant_id=? AND job_id=? AND page_id=? AND state='SUCCEEDED'
                    AND octet_length(report_bytes) BETWEEN 1 AND ? FOR SHARE
                """)) {
            query.setString(1, tenant);
            query.setString(2, export.jobId());
            query.setString(3, page);
            query.setInt(4, GenerationArtifactReportEvidence.MAX_REPORT_BYTES);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalStateException("Dataset reclaim lacks a bounded successful Worker receipt");
                }
                var owner = new GenerationExecutionOwner(rows.getString("execution_owner_id"),
                        rows.getString("execution_owner_incarnation"), rows.getLong("execution_owner_token"));
                var source = version.definition().source();
                var execution = new GenerationJobKey(tenant, export.jobId()).executionId();
                var identity = new GenerationArtifactReportEvidence.Identity(execution, page, export.generation(),
                        source.id(), source.snapshot(), rows.getLong("fencing_token"),
                        rows.getLong("owner_epoch"), owner);
                var authority = authority(export.storageAuthorityBase64());
                var report = org.pangrova.protocol.storage.ArtifactStorageAuthorityContract.isOssCandidate(authority)
                        ? GenerationArtifactReportEvidence.verifyQualifiedOrderedReport(rows.getBytes("report_bytes"),
                                rows.getString("report_sha256"), identity, authority)
                        : GenerationArtifactReportEvidence.verify(rows.getBytes("report_bytes"),
                                rows.getString("report_sha256"), identity);
                report.requirePageCoordinates(rows.getInt("stage_id"), rows.getInt("partition_id"),
                        rows.getInt("attempt_id"));
                if (report.outputs().size() > TabularOutputCohortContract.MAX_CHUNKS_PER_PAGE) {
                    throw new IllegalStateException("Dataset reclaim Worker receipt exceeds its object limit");
                }
                return report.outputs();
            }
        }
    }
    private static org.pangrova.protocol.v2.ArtifactStorageAuthority authority(String stored) {
        try {
            return org.pangrova.protocol.v2.ArtifactStorageAuthority.parseFrom(Base64.getDecoder().decode(stored));
        } catch (com.google.protobuf.InvalidProtocolBufferException invalid) {
            throw new IllegalStateException("Dataset reclaim lost its frozen storage authority", invalid);
        }
    }

}
