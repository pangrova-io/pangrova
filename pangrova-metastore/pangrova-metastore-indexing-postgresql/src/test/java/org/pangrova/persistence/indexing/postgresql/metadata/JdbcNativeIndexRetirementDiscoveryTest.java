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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

    @Test
    void exactOutputHandoffAndExternalMediaPinSerializeInBothDirections() throws Exception {
        for (boolean reclaimFirst : new boolean[]{true, false}) {
            for (boolean commitFirst : new boolean[]{true, false}) {
                verifyOutputCustody(MigratedPostgres.create(), reclaimFirst, commitFirst);
            }
        }
    }

    static void verifyOutputCustody(DataSource source, boolean reclaimFirst, boolean commitFirst) throws Exception {
        NativeRetiredPublication publication;
        java.util.List<org.pangrova.persistence.indexing.api.metadata.IndexCleanup.NativeRetiredOutput> page;
        try (var seed = source.getConnection()) {
            seedRetiredPublication(seed, "index-owner", "retired", NOW);
            publication = JdbcNativeIndexRetiredOutputs.poll(seed, "index-owner", NOW.plusSeconds(1), 1).get(0);
            seed.setAutoCommit(false);
            page = JdbcNativeIndexRetiredOutputs.readPendingPage(seed, publication, 4).orElseThrow();
            assertThat(page).hasSize(1);
            seed.rollback();
        }
        var revision = page.get(0).revision();
        try (var first = source.getConnection(); var second = source.getConnection()) {
            first.setAutoCommit(false);
            second.setAutoCommit(false);
            int contender = second.unwrap(org.postgresql.PGConnection.class).getBackendPID();
            var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                java.util.concurrent.Future<?> outcome;
                if (reclaimFirst) {
                    assertThat(JdbcNativeIndexRetiredOutputs.reserveAttempt(first, publication, () -> {})).isTrue();
                    assertThat(JdbcNativeIndexRetiredOutputs.reserveOutputPage(first, publication, 4, page, () -> {}))
                            .isTrue();
                    assertReservation(first, true);
                    outcome = executor.submit(() -> {
                        if (commitFirst) {
                            assertThatThrownBy(() -> addDatasetMediaOwner(second, "late", revision, null, true))
                                    .hasMessageContaining("Dataset media object version is held by exact cleanup");
                            second.rollback();
                            assertThatThrownBy(() -> addDatasetMediaOwner(second, "known", revision, "warehouse", true))
                                    .hasMessageContaining("Dataset media object version is held by exact cleanup");
                            second.rollback();
                            addDatasetMediaOwner(second, "other-bucket", revision, "independent-bucket", true);
                            var other = new org.pangrova.common.file.ExactObjectRevision(revision.provider(),
                                    revision.scopeSha256(), revision.objectKey(), "different-version", revision.sizeBytes());
                            addDatasetMediaOwner(second, "other-version", other, "warehouse", true);
                        } else {
                            addDatasetMediaOwner(second, "rollback", revision, "warehouse", true);
                        }
                        return null;
                    });
                } else {
                    addDatasetMediaOwner(first, "winner", revision, "warehouse", true);
                    outcome = executor.submit(() -> {
                        assertThat(JdbcNativeIndexRetiredOutputs.reserveAttempt(second, publication, () -> {})).isTrue();
                        assertThat(JdbcNativeIndexRetiredOutputs.reserveOutputPage(second, publication, 4, page, () -> {}))
                                .isEqualTo(!commitFirst);
                        assertReservation(second, !commitFirst);
                        return null;
                    });
                }
                try (var probe = first.prepareStatement("SELECT cardinality(pg_blocking_pids(?))>0")) {
                    probe.setInt(1, contender);
                    org.awaitility.Awaitility.await("exact Native output and Dataset pin wait on same version")
                            .pollInSameThread().atMost(Duration.ofSeconds(5)).until(() -> lockIsBlocked(probe));
                } finally {
                    if (commitFirst) {
                        first.commit();
                    } else {
                        first.rollback();
                    }
                }
                outcome.get(5, java.util.concurrent.TimeUnit.SECONDS);
                second.rollback();
            } finally {
                executor.shutdownNow();
            }
        }
        try (var check = source.getConnection()) {
            check.setAutoCommit(false);
            assertReservation(check, reclaimFirst && commitFirst);
            if (reclaimFirst && commitFirst) {
                // Original exact handoff is restart-safe; an attempted provider request is not absence.
                assertThat(JdbcNativeIndexRetiredOutputs.reserveOutputPage(check, publication, 4, page, () -> {}))
                        .isTrue();
                assertReservation(check, true);
                assertThatThrownBy(() -> execute(check, "UPDATE artifact_build_outputs "
                        + "SET native_index_reclaim_reserved_at=NULL WHERE tenant_id='index-owner'"))
                        .hasMessageContaining("irreversible");
            }
            check.rollback();
        }
    }

    private static boolean lockIsBlocked(java.sql.PreparedStatement probe) throws java.sql.SQLException {
        try (var rows = probe.executeQuery()) {
            return rows.next() && rows.getBoolean(1);
        }
    }

    private static void assertReservation(Connection connection, boolean reserved) throws java.sql.SQLException {
        try (var query = connection.createStatement(); var rows = query.executeQuery("""
                SELECT native_index_reclaim_reserved_at IS NOT NULL,native_index_reclaimed_at
                FROM artifact_build_outputs WHERE tenant_id='index-owner'
                """)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getBoolean(1)).isEqualTo(reserved);
            assertThat(rows.getTimestamp(2)).isNull();
            assertThat(rows.next()).isFalse();
        }
    }

    private static void addDatasetMediaOwner(Connection connection, String dataset,
            org.pangrova.common.file.ExactObjectRevision revision, String bucket, boolean checkCustody) throws java.sql.SQLException {
        var incarnation = java.util.UUID.randomUUID();
        if (bucket != null) {
            try (var profile = connection.prepareStatement("""
                    INSERT INTO storage_profile_definitions
                        (name,incarnation_id,revision,storage_type,bucket,object_prefix,endpoint,region,options)
                    VALUES(?, ?,1,'OSS',?,'','https://stage.example','us-east-1','{}')
                    """)) {
                profile.setString(1, dataset);
                profile.setObject(2, incarnation);
                profile.setString(3, bucket);
                profile.executeUpdate();
            }
        }
        if (checkCustody) {
            var identity = new org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.ObjectVersion(
                    revision.provider().name(), revision.objectKey(), revision.versionId());
            org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.requireAvailable(connection,
                    java.util.List.of(new org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.VersionPin(incarnation, 1, identity)));
        }
        try (var version = connection.prepareStatement("""
                INSERT INTO training_dataset_versions
                    (tenant_id,catalog_name,schema_name,dataset_name,version,owner_principal,definition_json,
                     definition_sha256,normalized_plan,normalized_plan_sha256,split_kind,split_seed,created_at)
                VALUES('media-tenant','lake','ml',?,1,'owner', '{"external_media":{"members":[{}]},"source_snapshots":{"lake.raw.labels":"1"}}',repeat('d',64),
                       decode('01','hex'),repeat('e',64),'ALL',0,clock_timestamp())
                """);
                var owner = connection.prepareStatement("""
                INSERT INTO training_dataset_lifecycle
                    (tenant_id,catalog_name,schema_name,dataset_name,version,source_id,source_snapshot,source_format,
                     source_uuid,source_location,source_schema_fingerprint,source_catalog_sha256,read_strategy,
                     columns_json,output_schema_bytes,output_schema_sha256,retention_until,pin_owner,updated_at)
                VALUES('media-tenant','lake','ml',?,1,'lake.raw.labels','1','ICEBERG','source',
                    's3://dataset-table/labels','schema',repeat('c',64),'SNAPSHOT','["label"]',decode('01','hex'),
                    repeat('a',64),clock_timestamp()-interval '1 day',?,clock_timestamp())
                """)) {
            version.setString(1, dataset);
            version.executeUpdate();
            owner.setString(1, dataset);
            owner.setString(2, dataset);
            owner.executeUpdate();
        }
        enrollDatasetMember(connection, dataset);
        // Use the real commitment constraints and guards, not a physical provider mutation.
        try (var proof = connection.prepareStatement("""
                WITH receipt AS (
                    SELECT jsonb_build_array(jsonb_build_object('profileIncarnation',CAST(? AS text),
                        'profileRevision',1,'object',jsonb_build_object('provider','OSS','scopeSha256',repeat('f',64),
                            'objectKey',CAST(? AS text),'versionId',CAST(? AS text)))) AS members
                ), page AS (
                    SELECT members,encode(sha256(convert_to(members::text,'UTF8')),'hex') AS digest FROM receipt
                ), root AS (
                    INSERT INTO training_dataset_external_media_roots
                        (tenant_id,catalog_name,schema_name,dataset_name,version,definition_sha256,root_sha256,
                         proof_metadata,recorded_at,page_sha256s)
                    SELECT 'media-tenant','lake','ml',?,1,repeat('d',64),repeat('f',64),'{"memberCount":1}',
                        clock_timestamp(),ARRAY[digest] FROM page RETURNING *
                )
                INSERT INTO training_dataset_external_media_pages
                    (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,members,page_sha256)
                SELECT tenant_id,catalog_name,schema_name,dataset_name,version,0,members,digest FROM root,page
                """)) {
            proof.setString(1, incarnation.toString());
            proof.setString(2, revision.objectKey());
            proof.setString(3, revision.versionId());
            proof.setString(4, dataset);
            proof.executeUpdate();
        }
    }

    private static void enrollDatasetMember(Connection connection, String dataset) throws java.sql.SQLException {
        try (var member = connection.prepareStatement("""
                INSERT INTO dataset_source_retention_members
                    (tenant_id,catalog_name,schema_name,dataset_name,version,ordinal,source_id,source_snapshot,
                     source_format,source_uuid,source_location,source_schema_fingerprint,source_catalog_sha256,
                     source_identity,pin_owner,pin_state)
                SELECT tenant_id,catalog_name,schema_name,dataset_name,version,0,source_id,source_snapshot,
                    source_format,source_uuid,source_location,source_schema_fingerprint,source_catalog_sha256,
                    'source-identity',pin_owner,'ABSENT'
                FROM training_dataset_lifecycle WHERE dataset_name=?
                """);
                var intentMember = connection.prepareStatement("UPDATE dataset_source_retention_members "
                        + "SET pin_state='INTENDED' WHERE dataset_name=?");
                var intentOwner = connection.prepareStatement("""
                        UPDATE training_dataset_lifecycle SET state='PUBLISHING',pin_state='INTENDED',
                            publication_principal='owner',authorization_scope_bytes=decode('01','hex')
                        WHERE dataset_name=?
                        """);
                var pinMember = connection.prepareStatement("UPDATE dataset_source_retention_members "
                        + "SET pin_state='PINNED' WHERE dataset_name=?");
                var pinOwner = connection.prepareStatement("UPDATE training_dataset_lifecycle "
                        + "SET pin_state='PINNED' WHERE dataset_name=?")) {
            for (var action : java.util.List.of(member, intentMember, intentOwner, pinMember, pinOwner)) {
                action.setString(1, dataset);
                assertThat(action.executeUpdate()).isOne();
            }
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
