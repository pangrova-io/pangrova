package org.pangrova.testing.integration.e2e.ai;

import javax.sql.DataSource;
import java.sql.ResultSet;
import java.sql.SQLException;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;

import static org.assertj.core.api.Assertions.assertThat;

/** Reads only terminal metadata produced by the actual SQL/queue/Native path; never submits work. */
public final class GeneratedSqlPublicationAssertions {
    private GeneratedSqlPublicationAssertions() {}

    static void requirePublished(DataSource dataSource, String table) throws SQLException {
        requireColumnPublished(dataSource, table, "embedding");
    }

    public record PublicationReceipt(String snapshot, String commitFingerprint, long totalBytes,
            String manifestDigest, java.util.Set<String> workerIncarnations) {}

    /** Each generated target must have its own actual publication while retaining the original commit identity. */
    static PublicationReceipt requireColumnPublished(DataSource dataSource, String table, String target)
            throws SQLException {
        return requireColumnPublished(dataSource, table, target, 1);
    }

    /** The fixture commits one physical source object per row, each with its own independently fenced pair. */
    static PublicationReceipt requireColumnPublished(DataSource dataSource, String table, String target,
            int expectedRows) throws SQLException {
        return requireColumnPublished(dataSource, "default", table, target, expectedRows);
    }

    public static PublicationReceipt requireColumnPublished(DataSource dataSource, String catalog, String table,
            String target, int expectedRows) throws SQLException {
        String snapshot;
        String fingerprint;
        String digest;
        long bytes;
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                SELECT g.active_generation, g.active_source_snapshot, m.manifest_sha256,
                       m.object_count, m.row_count, m.total_bytes, j.state, j.expected_pages,
                       j.completed_pages, e.commit_fingerprint, e.processed
                FROM generated_value_artifacts g
                JOIN generated_value_generation_manifests m
                  ON m.tenant_id=g.tenant_id AND m.artifact_id=g.artifact_id
                 AND m.generation=g.active_generation AND m.source_snapshot=g.active_source_snapshot
                JOIN artifact_build_jobs j
                  ON j.tenant_id=m.tenant_id AND j.artifact_id=m.artifact_id
                 AND j.staging_generation=m.generation AND j.source_snapshot=m.source_snapshot
                JOIN index_commit_log e
                  ON e.tenant_id=g.tenant_id AND e.catalog_name=g.catalog_name
                 AND e.schema_name=g.schema_name AND e.table_name=g.table_name
                 AND e.snapshot_id=m.source_snapshot
                WHERE g.catalog_name=? AND g.schema_name='default'
                  AND g.table_name=? AND g.target_column=? AND m.state='ACTIVE'
                """)) {
            statement.setString(1, catalog);
            statement.setString(2, table);
            statement.setString(3, target);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).as("Native generation must be published from the authentic commit event").isTrue();
                assertThat(rows.getString(1)).isNotBlank();
                assertThat(rows.getString(2)).isNotBlank();
                assertThat(rows.getString(3)).matches("[0-9a-f]{64}");
                assertThat(rows.getLong(4)).isEqualTo(2L * expectedRows);
                assertThat(rows.getLong(5)).isEqualTo(expectedRows);
                assertThat(rows.getLong(6)).isPositive();
                assertThat(rows.getString(7)).isEqualTo("PUBLISHED");
                assertThat(rows.getInt(8)).isEqualTo(expectedRows);
                assertThat(rows.getInt(9)).isEqualTo(rows.getInt(8));
                assertThat(rows.getString(10)).matches("[0-9a-f]{64}");
                assertThat(rows.getBoolean(11)).isTrue();
                snapshot = rows.getString(2);
                fingerprint = rows.getString(10);
                bytes = rows.getLong(6);
                digest = rows.getString(3);
                assertThat(rows.next()).as("Exactly one generation/event identity for this target and write").isFalse();
            }
        }
        var workers = requireNativeOutputs(dataSource, catalog, table, target, expectedRows, digest);
        return new PublicationReceipt(snapshot, fingerprint, bytes, digest, workers);
    }

    /** Exact original receipt for a public derived Dataset; no fixture-created metadata. */
    public record NativeReceipt(String artifactId, String generation, String sourceId, String sourceSnapshot,
            String manifestSha256, String targetColumn, String modelSignatureSha256) {}

    public static NativeReceipt requireNativeReceipt(DataSource dataSource, String catalog, String table,
            String target, String manifestDigest) throws SQLException {
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                SELECT m.artifact_id,m.generation,m.source_id,m.source_snapshot,m.manifest_sha256,
                       d.stage_graph_bytes,d.stage_graph_sha256
                FROM generated_value_artifacts g
                JOIN generated_value_generation_manifests m
                  ON m.tenant_id=g.tenant_id AND m.artifact_id=g.artifact_id
                 AND m.generation=g.active_generation AND m.source_snapshot=g.active_source_snapshot
                JOIN artifact_build_jobs j
                  ON j.tenant_id=m.tenant_id AND j.artifact_id=m.artifact_id
                 AND j.staging_generation=m.generation AND j.source_snapshot=m.source_snapshot
                JOIN artifact_build_dispatch_specs d ON d.tenant_id=j.tenant_id AND d.job_id=j.job_id
                WHERE g.catalog_name=? AND g.schema_name='default' AND g.table_name=?
                  AND g.target_column=? AND m.manifest_sha256=? AND m.state='ACTIVE' AND j.state='PUBLISHED'
                """)) {
            statement.setString(1, catalog);
            statement.setString(2, table);
            statement.setString(3, target);
            statement.setString(4, manifestDigest);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).as("Original published model dispatch must exist").isTrue();
                var graph = org.pangrova.generation.codec.execution.GenerationStageGraphCodec.decode(
                        rows.getBytes(6), rows.getString(7));
                var model = graph.modelSnapshots().stream().filter(snapshot ->
                        snapshot.logicalName().equals(SharedAiProvider.EMBEDDING_LOGICAL_MODEL)).toList();
                assertThat(model).hasSize(1);
                var receipt = new NativeReceipt(rows.getString(1), rows.getString(2), rows.getString(3),
                        rows.getString(4), rows.getString(5), target, model.get(0).signature());
                assertThat(rows.next()).as("Only one exact generation dispatch may satisfy the receipt").isFalse();
                return receipt;
            }
        }
    }

    private static java.util.Set<String> requireNativeOutputs(DataSource dataSource, String catalog,
            String table, String target, int expectedPages, String digest) throws SQLException {
        var workers = new java.util.HashSet<String>();
        try (var connection = dataSource.getConnection(); var statement = connection.prepareStatement("""
                SELECT o.object_role,o.size_bytes,o.row_count,o.checksum_sha256,
                       p.report_bytes,p.report_sha256,p.execution_owner_token,
                       p.execution_owner_id,p.execution_owner_incarnation,p.fencing_token,
                       j.publication_execution_owner_id,j.publication_execution_owner_incarnation,
                       j.publication_execution_owner_token,j.tenant_id,j.job_id,p.page_id,
                       j.source_id,j.source_snapshot,j.staging_generation,r.execution_id
                FROM generated_value_artifacts g
                JOIN artifact_build_jobs j ON j.tenant_id=g.tenant_id AND j.artifact_id=g.artifact_id
                  AND j.staging_generation=g.active_generation AND j.state='PUBLISHED'
                JOIN artifact_build_pages p ON p.tenant_id=j.tenant_id AND p.job_id=j.job_id
                  AND p.state='SUCCEEDED' AND p.page_kind='SOURCE_MAP'
                JOIN artifact_build_outputs o ON o.tenant_id=p.tenant_id AND o.job_id=p.job_id AND o.page_id=p.page_id
                JOIN artifact_execution_routes r ON r.tenant_id=j.tenant_id AND r.job_id=j.job_id
                JOIN generated_value_generation_manifests m
                  ON m.tenant_id=g.tenant_id AND m.artifact_id=g.artifact_id AND m.generation=g.active_generation
                WHERE g.catalog_name=? AND g.schema_name='default' AND g.table_name=? AND g.target_column=?
                  AND m.manifest_sha256=? AND m.state='ACTIVE'
                """)) {
            statement.setString(1, catalog);
            statement.setString(2, table);
            statement.setString(3, target);
            statement.setString(4, digest);
            var roles = new java.util.HashMap<String, java.util.List<String>>();
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    roles.computeIfAbsent(rows.getString("page_id"), ignored -> new java.util.ArrayList<>())
                            .add(rows.getString(1));
                    assertThat(rows.getLong(2)).isPositive();
                    assertThat(rows.getLong(3)).isEqualTo(1);
                    assertThat(rows.getString(4)).matches("[0-9a-f]{64}");
                    workers.add(requireFencedReport(rows));
                }
            }
            assertThat(roles).hasSize(expectedPages);
            roles.values().forEach(pair -> assertThat(pair)
                    .containsExactlyInAnyOrder("GENERATED_VALUES", "ROW_LOCATORS"));
            return java.util.Set.copyOf(workers);
        }
    }

    private static String requireFencedReport(ResultSet row) throws SQLException {
        byte[] bytes = row.getBytes("report_bytes");
        assertThat(bytes).isNotEmpty();
        assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(row.getString("report_sha256"));
        TaskReport report;
        try {
            report = TaskReport.parseFrom(bytes);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new AssertionError("Stored Native report must be the original canonical wire report", malformed);
        }
        String executionId = new GenerationJobKey(row.getString("tenant_id"), row.getString("job_id"))
                .executionId();
        assertThat(row.getString("execution_id")).isEqualTo(executionId);
        assertThat(report.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
        assertThat(report.hasArtifactWork()).isTrue();
        assertThat(report.getAttempt().getQueryOrJobId()).isEqualTo(executionId);
        var owner = report.getAttempt().getExecutionOwner();
        assertThat(owner.getOwnerId()).isNotBlank().isEqualTo(row.getString("execution_owner_id"));
        assertThat(owner.getOwnerIncarnation()).isNotBlank().isEqualTo(row.getString("execution_owner_incarnation"));
        assertThat(owner.getFencingToken()).isPositive().isEqualTo(row.getLong("execution_owner_token"));
        var work = report.getArtifactWork();
        assertThat(work.getJobId()).isEqualTo(executionId);
        assertThat(work.getPageId()).isEqualTo(row.getString("page_id"));
        assertThat(work.getFencingToken()).isPositive().isEqualTo(row.getLong("fencing_token"))
                .isEqualTo(report.getAttempt().getFencingToken());
        assertThat(work.getSourceId()).isEqualTo(row.getString("source_id"));
        assertThat(work.getSourceSnapshot()).isEqualTo(row.getString("source_snapshot"));
        assertThat(work.getStagingGeneration()).isEqualTo(row.getString("staging_generation"));
        assertThat(work.hasError()).isFalse();
        assertThat(row.getString("publication_execution_owner_id")).isNotBlank();
        assertThat(row.getString("publication_execution_owner_incarnation")).isNotBlank();
        long publicationToken = row.getLong("publication_execution_owner_token");
        assertThat(publicationToken).as("Publication cannot precede its completed computation owner")
                .isGreaterThanOrEqualTo(owner.getFencingToken());
        if (publicationToken == owner.getFencingToken()) {
            assertThat(row.getString("publication_execution_owner_id")).isEqualTo(owner.getOwnerId());
            assertThat(row.getString("publication_execution_owner_incarnation")).isEqualTo(owner.getOwnerIncarnation());
        }
        String worker = report.getAttempt().getWorkerExecutionIdentity().getIncarnationId();
        assertThat(worker).isNotBlank();
        return worker;
    }
}
