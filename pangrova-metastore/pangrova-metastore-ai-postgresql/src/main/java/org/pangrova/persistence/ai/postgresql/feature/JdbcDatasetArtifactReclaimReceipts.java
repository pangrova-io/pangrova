package org.pangrova.persistence.ai.postgresql.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaim;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaimCompletion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.file.ExactObjectRevision;

import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.ObjectVersion;

import java.net.URI;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Exact immutable retirement row; callers hold the lifecycle lock and verify source/reader drain. */
final class JdbcDatasetArtifactReclaimReceipts {
    private JdbcDatasetArtifactReclaimReceipts() {}

    private static final String IDENTITY = """
            o.tenant_id=? AND o.job_id=? AND o.page_id=? AND o.object_id=? AND o.opaque_uri=?
            AND o.size_bytes=? AND o.checksum_sha256=? AND o.s3_version_id IS NOT DISTINCT FROM ?
            AND o.exact_revision_provider IS NOT DISTINCT FROM ?
            AND o.exact_revision_scope_sha256 IS NOT DISTINCT FROM ?
            AND o.exact_revision_key IS NOT DISTINCT FROM ?
            AND o.exact_revision_version IS NOT DISTINCT FROM ?
            AND o.object_role='TABULAR_DATA' AND o.object_scope='WORK_UNIT'
            AND EXISTS (SELECT 1 FROM artifact_build_jobs j
                 LEFT JOIN training_dataset_reclaim_headers h USING(tenant_id,job_id)
                 WHERE (j.tenant_id,j.job_id)=(o.tenant_id,o.job_id)
                 AND ((j.state IN ('FAILED','CANCELLED') AND h.job_id IS NULL)
                   OR (j.state='PUBLISHED' AND h.manifest_sha256=j.manifest_sha256
                    AND EXISTS (SELECT 1 FROM training_dataset_reclaim_members m
                     WHERE (m.tenant_id,m.job_id,m.page_id,m.object_id)=(o.tenant_id,o.job_id,o.page_id,o.object_id)
                     AND m.receipt_sha256=dataset_reclaim_receipt(o)))))
            """;
    private static final String EXPORT_STATE = """
            (SELECT j.state FROM artifact_build_jobs j
                WHERE j.tenant_id=o.tenant_id AND j.job_id=o.job_id) AS export_state
            """;

    static boolean reserve(Connection connection, Version version, ArtifactReclaim receipt,
            ExactObjectRevision revision, Instant now) throws SQLException {
        var uri = URI.create(receipt.uri());
        if (!revision.matchesArtifact(uri, receipt.sizeBytes(), receipt.s3VersionId())
                || (receipt.exactRevision().isPresent() && !receipt.exactRevision().orElseThrow().equals(revision))
                || uri.getHost() == null || uri.getRawPath().indexOf('%') >= 0
                || !revision.objectKey().equals(uri.getPath().substring(1))) {
            return false;
        }
        var physical = List.of(new ObjectVersion(
                revision.provider().name(), revision.objectKey(), revision.versionId()));
        JdbcObjectVersionCustodyFence.lock(connection, physical, true);
        if (JdbcObjectVersionCustodyFence.activeDatasetMedia(connection, revision.provider().name(),
                uri.getAuthority(), physical)) {
            return false;
        }
        try (var query = connection.prepareStatement("""
                UPDATE artifact_build_outputs o
                SET training_reclaim_reserved_at=COALESCE(training_reclaim_reserved_at,?)
                WHERE o.training_reclaimed_at IS NULL AND
                """ + IDENTITY + " RETURNING o.*," + EXPORT_STATE)) {
            setInstant(query, 1, now);
            bind(query, 2, version, receipt);
            try (var rows = query.executeQuery()) {
                return requireOriginal(connection, version, receipt, rows);
            }
        }
    }

    static boolean current(Connection connection, Version version, ArtifactReclaim receipt) throws SQLException {
        try (var query = connection.prepareStatement("SELECT o.*," + EXPORT_STATE
                + " FROM artifact_build_outputs o WHERE " + IDENTITY + " AND o.training_reclaimed_at IS NULL")) {
            bind(query, 1, version, receipt);
            try (var rows = query.executeQuery()) {
                return requireOriginal(connection, version, receipt, rows);
            }
        }
    }

    static boolean record(Connection connection, Version version,
            ArtifactReclaimCompletion completion, Instant now) throws SQLException {
        try (var query = connection.prepareStatement("""
                UPDATE artifact_build_outputs o SET training_reclaimed_at=COALESCE(training_reclaimed_at,?),
                    training_reclaim_observation=COALESCE(training_reclaim_observation,?),
                    training_reclaim_absence_reason=COALESCE(training_reclaim_absence_reason,?)
                WHERE (o.training_reclaimed_at IS NULL AND o.training_reclaim_reserved_at IS NOT NULL OR
                    (o.training_reclaim_observation=? AND o.training_reclaim_absence_reason=?))
                AND
                """ + IDENTITY + " RETURNING o.*," + EXPORT_STATE)) {
            setInstant(query, 1, now);
            query.setString(2, completion.evidence().observation().name());
            query.setString(3, completion.evidence().absenceReason().name());
            query.setString(4, completion.evidence().observation().name());
            query.setString(5, completion.evidence().absenceReason().name());
            bind(query, 6, version, completion.receipt());
            try (var rows = query.executeQuery()) {
                return requireOriginal(connection, version, completion.receipt(), rows);
            }
        }
    }

    private static boolean requireOriginal(Connection connection, Version version,
            ArtifactReclaim receipt, ResultSet rows) throws SQLException {
        if (!rows.next()) return false;
        if (!"PUBLISHED".equals(rows.getString("export_state"))) {
            new JdbcDatasetUnpublishedReclaim(connection, version).requireOriginal(receipt.pageId(),
                    JdbcTrainingReadIndex.originalOutput(rows));
        }
        return true;
    }

    private static void bind(PreparedStatement query, int index, Version version, ArtifactReclaim receipt)
            throws SQLException {
        query.setString(index++, version.definition().key().id().tenantId());
        query.setString(index++, receipt.jobId());
        query.setString(index++, receipt.pageId());
        query.setString(index++, receipt.objectId());
        query.setString(index++, receipt.uri());
        query.setLong(index++, receipt.sizeBytes());
        query.setString(index++, receipt.checksumSha256());
        query.setString(index++, receipt.s3VersionId().isEmpty() ? null : receipt.s3VersionId());
        var revision = receipt.exactRevision();
        query.setString(index++, revision.map(value -> value.provider().name()).orElse(null));
        query.setString(index++, revision.map(ExactObjectRevision::scopeSha256).orElse(null));
        query.setString(index++, revision.map(ExactObjectRevision::objectKey).orElse(null));
        query.setString(index, revision.map(ExactObjectRevision::versionId).orElse(null));
    }
}
