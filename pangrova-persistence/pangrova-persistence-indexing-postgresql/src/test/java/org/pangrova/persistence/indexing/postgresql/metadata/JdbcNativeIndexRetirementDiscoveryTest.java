package org.pangrova.persistence.indexing.postgresql.metadata;

import org.junit.jupiter.api.Test;
import org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeRetiredPublication;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcNativeIndexRetirementDiscoveryTest {
    private static final Instant NOW = Instant.parse("2026-12-01T00:00:00Z");

    @Test
    void droppingTheDescriptorRetiresOnlyTheNativeManifestInTheSameTransaction() throws Exception {
        try (var db = MigratedPostgres.create().getConnection()) {
            seedPublication(db, "drop-owner", "live", null);
            seedRetiredPublication(db, "drop-owner", "old", NOW);
            var cutoff = Instant.now().plus(Duration.ofDays(1));
            db.setAutoCommit(false);
            execute(db, "UPDATE index_descriptors SET state='DROPPED',updated_at=? WHERE index_id='live'", NOW);
            assertThat(JdbcNativeIndexRetiredOutputs.poll(db, "drop-owner", cutoff, 2))
                    .extracting(NativeRetiredPublication::indexId).containsExactly("old", "live");
            db.rollback();
            assertThat(JdbcNativeIndexRetiredOutputs.poll(db, "drop-owner", cutoff, 2))
                    .extracting(NativeRetiredPublication::indexId).containsExactly("old");
            execute(db, "UPDATE index_descriptors SET state='DROPPED',updated_at=? WHERE index_id='live'", NOW);
            db.commit();
            execute(db, "UPDATE index_descriptors SET state='DROPPED' WHERE index_id='old'");
            try (var query = db.createStatement(); var rows = query.executeQuery("""
                    SELECT m.index_id,m.retirement_reason,p.state,j.native_index_reclaimed_at
                    FROM index_generation_manifests m JOIN artifact_snapshot_pins p USING(index_id,generation)
                    JOIN artifact_build_jobs j ON j.job_id=p.job_id AND j.tenant_id=p.tenant_id
                    WHERE p.tenant_id='drop-owner' ORDER BY m.index_id
                    """)) {
                for (var index : java.util.List.of("live", "old")) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo(index);
                    assertThat(rows.getString(2)).isEqualTo(index.equals("live") ? "index_dropped" : "superseded");
                    assertThat(rows.getString(3)).isEqualTo("PINNED");
                    assertThat(rows.getTimestamp(4)).isNull();
                }
                assertThat(rows.next()).isFalse();
            }
            db.rollback();
        }
    }

    @Test
    void filtersTheOriginalTenantBeforeApplyingTheBoundedPage() throws Exception {
        verifyDiscovery(MigratedPostgres.create());
    }

    static void verifyDiscovery(DataSource source) throws Exception {
        try (var connection = source.getConnection()) {
            seedRetiredPublication(connection, "other", "older-foreign", NOW.minusSeconds(3));
            seedRetiredPublication(connection, "signed", "first-original", NOW.minusSeconds(2));
            seedRetiredPublication(connection, "signed", "second-original", NOW.minusSeconds(1));

            assertThat(JdbcNativeIndexRetiredOutputs.poll(connection, "signed", NOW, 1))
                    .extracting(NativeRetiredPublication::indexId).containsExactly("first-original");
            assertThat(JdbcNativeIndexRetiredOutputs.poll(connection, "signed", NOW, 2))
                    .extracting(NativeRetiredPublication::indexId).containsExactly("first-original", "second-original");
            assertThat(JdbcNativeIndexRetiredOutputs.poll(connection, "other", NOW, 1))
                    .extracting(NativeRetiredPublication::indexId).containsExactly("older-foreign");
            assertThat(JdbcNativeIndexRetiredOutputs.poll(connection, "absent", NOW, 1)).isEmpty();
            assertThat(JdbcNativeIndexRetiredOutputs.poll(connection, "signed", NOW.minusSeconds(3), 1)).isEmpty();

            seedRetiredPublication(connection, "cutoff", "strictly-older", NOW.minusMillis(1));
            seedRetiredPublication(connection, "cutoff", "at-cutoff", NOW);
            seedRetiredPublication(connection, "cutoff", "strictly-newer", NOW.plusMillis(1));
            assertThat(JdbcNativeIndexRetiredOutputs.poll(connection, "cutoff", NOW, 3))
                    .extracting(NativeRetiredPublication::indexId).containsExactly("strictly-older");
            assertThat(JdbcNativeIndexRetiredOutputs.poll(connection, "cutoff", NOW.plusMillis(1), 3))
                    .extracting(NativeRetiredPublication::indexId).containsExactly("strictly-older", "at-cutoff");
        }
    }

    @Test
    void retryReservationUsesTheSameDatabaseClockAsDiscovery() throws Exception {
        verifyRetryClock(MigratedPostgres.create());
    }

    static void verifyRetryClock(DataSource source) throws Exception {
        try (var connection = source.getConnection()) {
            connection.setAutoCommit(false);
            seedRetiredPublication(connection, "signed-clock", "db-clock", NOW.minusMillis(1));
            execute(connection, """
                    UPDATE artifact_snapshot_pins SET cleanup_retry_at=CURRENT_TIMESTAMP - INTERVAL '1 second'
                    WHERE tenant_id='signed-clock' AND pin_owner='db-clock-pin'
                    """);
            var publication = JdbcNativeIndexRetiredOutputs.poll(connection, "signed-clock", NOW, 1).get(0);
            var ownerChecks = new java.util.concurrent.atomic.AtomicInteger();
            assertThat(JdbcNativeIndexRetiredOutputs.reserveAttempt(
                    connection, publication, ownerChecks::incrementAndGet)).isTrue();
            assertThat(ownerChecks).hasValue(2);
            try (var read = connection.createStatement(); var rows = read.executeQuery("""
                    SELECT clock_timestamp(), cleanup_retry_at FROM artifact_snapshot_pins
                    WHERE tenant_id='signed-clock' AND pin_owner='db-clock-pin'
                    """)) {
                assertThat(rows.next()).isTrue();
                var remaining = Duration.between(rows.getTimestamp(1).toInstant(), rows.getTimestamp(2).toInstant());
                assertThat(remaining).isPositive().isLessThanOrEqualTo(Duration.ofMinutes(1));
                assertThat(rows.next()).isFalse();
            }
            assertThat(JdbcNativeIndexRetiredOutputs.reserveAttempt(
                    connection, publication, ownerChecks::incrementAndGet)).isFalse();
            assertThat(JdbcNativeIndexRetiredOutputs.poll(connection, "signed-clock", NOW, 1)).isEmpty();
            connection.rollback();
        }
    }

    private static void seedRetiredPublication(Connection connection, String tenant, String index, Instant retired)
            throws Exception {
        seedPublication(connection, tenant, index, retired);
    }

    private static void seedPublication(Connection connection, String tenant, String index, Instant retired)
            throws Exception {
        // Same PG-only ledger shape as SnapshotPinReleaseFenceIntegrationTest; no provider calls.
        String job = index + "-job";
        String schema = "a".repeat(64);
        String manifest = "b".repeat(64);
        execute(connection, """
                INSERT INTO index_descriptors (tenant_id,index_id,index_name,catalog_name,schema_name,table_name,
                     column_names,index_type,properties,state,generation,build_snapshot_id,created_at,updated_at)
                VALUES (?,?,?,'lake','raw','items','["body"]'::jsonb,'INVERTED','{}'::jsonb,?,0,
                        'snapshot-a',?,?)
                """, tenant, index, index, retired == null ? "READY" : "DROPPED", NOW, NOW);
        execute(connection, """
                INSERT INTO artifact_build_jobs (tenant_id,job_id,artifact_id,artifact_type,staging_generation,
                     source_id,source_snapshot,staging_uri,format_id,format_major,format_minor,schema_sha256,
                     writer_build_id,idempotency_key,expected_pages,completed_pages,state,created_at,updated_at,
                     publication_expected_updated_at,dependency_set_sha256,manifest_sha256,published_at,
                     published_object_count,published_row_count,published_total_bytes)
                VALUES (?,?,?,'TEXT_INDEX','0','lake.raw.items','snapshot-a','oss://warehouse/staging',
                        'pangrova.bm25.segment',1,0,?,'writer-a',?,1,1,'PUBLISHED',?,?,?,?,?,?,1,1,1)
                """, tenant, job, index, schema, job, NOW, NOW, NOW, "c".repeat(64), manifest, NOW);
        execute(connection, """
                INSERT INTO artifact_snapshot_pins (tenant_id,pin_owner,index_id,generation,attempt_id,source_id,
                     source_snapshot,principal,authorization_scope_bytes,state,job_id,created_at,updated_at,pinned_at)
                VALUES (?,?,?,0,'submission','lake.raw.items','snapshot-a','fixture',?,'PINNED',?,?,?,?)
                """, tenant, index + "-pin", index, new byte[] {1}, job, NOW, NOW, NOW);
        execute(connection, """
                INSERT INTO index_generation_manifests (index_id,generation,source_id,source_snapshot,artifact_type,
                     format_id,format_major,format_minor,schema_sha256,writer_build_id,object_count,row_count,
                     total_bytes,manifest_sha256,publication_epoch,state,published_at,retired_at,retirement_reason)
                VALUES (?,0,'lake.raw.items','snapshot-a','TEXT_INDEX','pangrova.bm25.segment',1,0,?,'writer-a',
                        1,1,1,?,1,?,?,?,?)
                """, index, schema, manifest, retired == null ? "ACTIVE" : "RETIRED", NOW, retired,
                retired == null ? null : "superseded");
        execute(connection, """
                INSERT INTO artifact_build_pages (tenant_id,job_id,page_id,stage_id,partition_id,page_ordinal,
                     page_kind,state,next_available_at,max_attempts,created_at,updated_at,
                     execution_owner_id,execution_owner_incarnation,execution_owner_token)
                VALUES (?,?,'original-page',0,0,0,'SOURCE_MAP','SUCCEEDED',?,1,?,?,'coordinator-a','incarnation-a',1)
                """, tenant, job, NOW, NOW, NOW);
        execute(connection, """
                INSERT INTO artifact_build_outputs (tenant_id,job_id,page_id,object_id,opaque_uri,object_role,
                     source_object_id,object_ordinal,object_scope,size_bytes,row_count,checksum_sha256,
                     exact_revision_provider,exact_revision_scope_sha256,exact_revision_key,exact_revision_version)
                VALUES (?,?,'original-page','segment-1',?,'TEXT_SEGMENT','source-1',0,'SOURCE_OBJECT',
                        1,1,?,'OSS',?,?,'original-version')
                """, tenant, job, "oss://warehouse/staging/" + index, "d".repeat(64), "e".repeat(64),
                "staging/" + index);
    }

    private static void execute(Connection connection, String sql, Object... parameters) throws Exception {
        try (var statement = connection.prepareStatement(sql)) {
            for (int index = 0; index < parameters.length; index++) {
                Object value = parameters[index];
                statement.setObject(index + 1, value instanceof Instant instant ? Timestamp.from(instant) : value);
            }
            assertThat(statement.executeUpdate()).isOne();
        }
    }
}
