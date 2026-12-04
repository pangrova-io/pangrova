package org.pangrova.persistence.generation.postgresql.job;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.generation.api.dependency.GenerationDependencySet;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Reads only synthetic immutable metadata in a fresh migrated PostgreSQL database. */
class GenerationCompleteOutputReadIntegrationTest extends ContainerTestBase {
    private static final String TENANT = "dataset-metadata-test";
    private static final String COMPLETE_JOB = "complete-metadata-read";
    private static final String INCOMPLETE_JOB = "incomplete-metadata-read";
    private static final String SCOPE = "8".repeat(64);
    private static final int OUTPUTS = 513;
    private static final Instant NOW = Instant.parse("2026-11-30T00:00:00Z");

    @Test
    void readsAllOutputsAcrossFetchWindowsWithoutChangingAnyRetirementState() throws Exception {
        verifyCompleteMetadataRead(MigratedPostgres.create());
    }

    @Test
    void readsOssRevisionMetadataAcrossFetchWindowsWithoutOpeningStorage() throws Exception {
        verifyCompleteMetadataRead(MigratedPostgres.create(), StorageType.OSS);
    }

    @Test
    void incompletePageBarrierStillRejectsMetadataRead() throws Exception {
        verifyIncompletePageBarrier(MigratedPostgres.create());
    }

    static void verifyCompleteMetadataRead(DataSource source) throws Exception {
        verifyCompleteMetadataRead(source, StorageType.S3);
    }

    static void verifyCompleteMetadataRead(DataSource source, StorageType provider) throws Exception {
        String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            insertJob(connection, COMPLETE_JOB, OUTPUTS, OUTPUTS, scheme);
            insertPagesAndOutputs(connection, provider, scheme);
            connection.commit();
        }
        var outputs = new PostgresGenerationJobReader(source).loadCompleteOutputs(TENANT, COMPLETE_JOB);
        assertThat(new PostgresGenerationJobReader(source).loadCompleteOutputs(TENANT, COMPLETE_JOB))
                .isEqualTo(outputs);
        assertThat(outputs).hasSize(OUTPUTS);
        for (int i = 0; i < OUTPUTS; i++) {
            var output = outputs.get(i);
            String key = "object-" + i;
            String version = "version-" + i;
            assertThat(output.objectId()).isEqualTo(key);
            assertThat(output.opaqueUri()).isEqualTo(scheme + "://fixture/" + key);
            assertThat(output.rowCount()).isEqualTo(i % 2L);
            assertThat(output.sizeBytes()).isEqualTo(64L + i);
            assertThat(output.s3VersionId()).isEqualTo(provider == StorageType.S3 ? version : "");
            assertThat(output.exactRevision()).contains(new ExactObjectRevision(provider, SCOPE,
                    key, version, 64L + i));
        }
        try (var connection = source.getConnection(); var statement = connection.prepareStatement("""
                SELECT j.state, count(o.object_id), count(o.training_reclaimed_at)
                FROM artifact_build_jobs j JOIN artifact_build_outputs o
                    ON o.tenant_id=j.tenant_id AND o.job_id=j.job_id
                WHERE j.tenant_id=? AND j.job_id=? GROUP BY j.state
                """)) {
            statement.setString(1, TENANT);
            statement.setString(2, COMPLETE_JOB);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("READY_TO_PUBLISH");
                assertThat(rows.getLong(2)).isEqualTo(OUTPUTS);
                assertThat(rows.getLong(3)).isZero();
                assertThat(rows.next()).isFalse();
            }
        }
    }

    static void verifyIncompletePageBarrier(DataSource source) throws Exception {
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            insertJob(connection, INCOMPLETE_JOB, 1, 0, "s3");
            connection.commit();
        }
        assertThatThrownBy(() -> new PostgresGenerationJobReader(source)
                .loadCompleteOutputs(TENANT, INCOMPLETE_JOB)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("page counter is inconsistent");
    }

    private static void insertJob(Connection connection, String job, int expected, int completed, String scheme)
            throws Exception {
        try (var statement = connection.prepareStatement("""
                INSERT INTO artifact_build_jobs (tenant_id,job_id,artifact_id,artifact_type,staging_generation,
                    source_id,source_snapshot,staging_uri,format_id,format_major,format_minor,schema_sha256,
                    writer_build_id,idempotency_key,expected_pages,completed_pages,state,created_at,updated_at,
                    publication_expected_updated_at,execution_kind,empty_partition_policy,dependency_set_sha256)
                VALUES (?,?,?,'TABULAR_EXPORT',?,'lake.raw.items','snapshot-a',?,
                    'pangrova.tabular-export.arrow-stream',1,0,?,'metadata-test-writer',?, ?,?,'READY_TO_PUBLISH',
                    ?,?,?,'EXPORT','ALLOW_ZERO_ROWS',?)
                """)) {
            statement.setString(1, TENANT);
            statement.setString(2, job);
            statement.setString(3, "training-dataset/" + "a".repeat(64));
            statement.setString(4, job);
            statement.setString(5, scheme + "://fixture/staging");
            statement.setString(6, "b".repeat(64));
            statement.setString(7, job);
            statement.setInt(8, expected);
            statement.setInt(9, completed);
            for (int i = 10; i <= 12; i++) {
                statement.setObject(i, NOW.atOffset(ZoneOffset.UTC));
            }
            statement.setString(13, GenerationDependencySet.sourceSnapshot("lake.raw.items", "snapshot-a").sha256());
            statement.executeUpdate();
        }
        try (var statement = connection.prepareStatement("""
                INSERT INTO artifact_build_dependencies (tenant_id,job_id,dependency_ordinal,dependency_kind,
                    dependency_id,dependency_version) VALUES (?,?,0,'SOURCE_SNAPSHOT','lake.raw.items','snapshot-a')
                """)) {
            statement.setString(1, TENANT);
            statement.setString(2, job);
            statement.executeUpdate();
        }
    }

    private static void insertPagesAndOutputs(Connection connection, StorageType provider, String scheme)
            throws Exception {
        try (var statement = connection.prepareStatement("""
                INSERT INTO artifact_build_pages (tenant_id,job_id,page_id,stage_id,partition_id,page_ordinal,
                    page_kind,state,next_available_at,max_attempts,created_at,updated_at,
                    attempt_id,fencing_token,execution_owner_id,execution_owner_incarnation,execution_owner_token)
                SELECT ?,?, 'page-' || lpad(i::text,6,'0'), 0,i,i,'SOURCE_MAP','SUCCEEDED',?,3,?,?,
                    0,1,'metadata-test-owner','metadata-test-incarnation',1
                FROM generate_series(0,?) AS rows(i)
                """)) {
            statement.setString(1, TENANT);
            statement.setString(2, COMPLETE_JOB);
            for (int i = 3; i <= 5; i++) {
                statement.setObject(i, NOW.atOffset(ZoneOffset.UTC));
            }
            statement.setInt(6, OUTPUTS - 1);
            assertThat(statement.executeUpdate()).isEqualTo(OUTPUTS);
        }
        // These are only V179 fixture descriptors. The read-side mapping neither owns a prepared
        // object nor admits a publication; this test does not exercise Native or provider access.
        try (var statement = connection.prepareStatement("""
                INSERT INTO artifact_build_outputs (tenant_id,job_id,page_id,object_id,opaque_uri,
                    object_role,source_object_id,object_ordinal,object_scope,size_bytes,row_count,checksum_sha256,
                    s3_version_id,exact_revision_provider,exact_revision_scope_sha256,exact_revision_key,
                    exact_revision_version)
                SELECT ?,?, 'page-' || lpad(i::text,6,'0'),'object-' || i,? || '://fixture/object-' || i,
                    'TABULAR_DATA','source-' || i,0,'WORK_UNIT',64+i,i%2,repeat('a',64),
                    CASE WHEN ?='S3' THEN 'version-' || i ELSE NULL END,?,?, 'object-' || i,'version-' || i
                FROM generate_series(0,?) AS rows(i)
                """)) {
            statement.setString(1, TENANT);
            statement.setString(2, COMPLETE_JOB);
            statement.setString(3, scheme);
            statement.setString(4, provider.name());
            statement.setString(5, provider.name());
            statement.setString(6, SCOPE);
            statement.setInt(7, OUTPUTS - 1);
            assertThat(statement.executeUpdate()).isEqualTo(OUTPUTS);
        }
    }
}
