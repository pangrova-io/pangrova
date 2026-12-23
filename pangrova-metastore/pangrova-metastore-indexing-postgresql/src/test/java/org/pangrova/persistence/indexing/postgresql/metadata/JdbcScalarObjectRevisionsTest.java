package org.pangrova.persistence.indexing.postgresql.metadata;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;
import org.pangrova.indexing.api.enums.IndexType;
import org.pangrova.metadata.testinfra.TableWriteAuthorityFixture;
import org.pangrova.persistence.catalog.api.exception.MetastoreException;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntent;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectReceipt;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectScope;
import org.pangrova.persistence.indexing.api.metadata.IndexFileMapping;
import org.pangrova.persistence.indexing.postgresql.build.JdbcIndexBuildClaimRepository;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.sql.Connection;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcScalarObjectRevisionsTest extends ContainerTestBase {
    private static final Instant NOW = Instant.parse("2026-12-01T00:00:00Z");
    private static final ObjectScope SCOPE = new ObjectScope("tenant", "lake", "raw", "original", 1);
    private static final String HASH = "a".repeat(64);

    @Test
    void originalObjectSurvivesRestartUntilMappedOrOrphanDeletionIsConfirmed() throws Exception {
        verifyNormalReclamation(SharedPostgresContainer.migratedDataSource("scalar_object_revisions"), true);
    }

    static void verifyNormalReclamation(DataSource source, boolean migrated) throws Exception {
        var store = open(source);
        String owner = UUID.randomUUID().toString();
        var claims = new JdbcIndexBuildClaimRepository(source);
        store.registerIndex(new IndexDescriptor("idx", "name", "lake", "raw", "events", List.of("value"),
                IndexType.HASH, Map.of(), IndexState.BUILDING, null, 0, "snapshot-0", null,
                NOW, NOW, "tenant").withSourceSchemaFingerprint("v2:" + "5".repeat(64)));
        assertThat(claims.tryClaim("idx", 0, owner, NOW)).isTrue();
        var mapped = new ScalarArtifactIntent("idx", 0, owner, "first", "oss://bucket/index/first.idx");
        var orphan = new ScalarArtifactIntent("idx", 0, owner, "second", "s3://bucket/index/second.idx");
        var first = reserveAndRecord(source, mapped, StorageType.OSS);
        var second = reserveAndRecord(source, orphan, StorageType.S3);
        assertThatThrownBy(() -> store.registerIndexFile(owner, mapping(mapped, "b".repeat(64))))
                .isInstanceOf(MetastoreException.class);
        store.registerIndexFile(owner, mapping(mapped, HASH));
        assertThat(claims.release("idx", 0, owner)).isTrue();
        assertThat(open(source).requireScalarObject(SCOPE, mapped.artifactPath(), false)).isEqualTo(first);
        deniedReclaim(store, mapped);
        deniedReclaim(store, orphan);
        assertThat(store.beginScalarArtifactReclaim(orphan)).isTrue();
        assertThat(open(source).requireScalarObject(SCOPE, orphan.artifactPath(), true)).isEqualTo(second);
        assertThat(store.beginScalarArtifactReclaim(orphan)).isTrue();
        assertThat(store.requireScalarObject(SCOPE, orphan.artifactPath(), true)).isEqualTo(second);
        if (migrated) store.reserveScalarObjectReclaim(SCOPE, orphan.artifactPath(), second);
        store.completeScalarArtifactReclaim(orphan);
        deniedReclaim(store, orphan);

        store.dropIndex("idx", NOW.plusSeconds(1));
        var dropped = store.findIndex("idx").orElseThrow();
        assertThat(store.retireDroppedIndexMappingPage("idx", dropped.updatedAt(), 0, 2).retiredCount()).isOne();
        var pending = store.pollMappedArtifactRetirements(2).get(0);
        assertThat(store.beginMappedArtifactReclaim(pending)).isTrue();
        assertThat(open(source).requireScalarObject(SCOPE, mapped.artifactPath(), true)).isEqualTo(first);
        assertThatThrownBy(() -> store.requireScalarObject(SCOPE, mapped.artifactPath(), false))
                .isInstanceOf(IllegalStateException.class);
        assertThat(store.beginMappedArtifactReclaim(pending)).isTrue();
        assertThat(store.requireScalarObject(SCOPE, mapped.artifactPath(), true)).isEqualTo(first);
        if (migrated) store.reserveScalarObjectReclaim(SCOPE, mapped.artifactPath(), first);
        store.completeMappedArtifactReclaim(pending);
        deniedReclaim(store, mapped);
        store.purgeIndex("idx");
    }

    private static ObjectReceipt reserveAndRecord(DataSource source, ScalarArtifactIntent intent, StorageType type)
            throws SQLException {
        String path = intent.artifactPath();
        var store = open(source);
        var target = new ExactObjectRevision.Target(type, "c".repeat(64),
                "index/" + intent.dataFilePath() + ".idx", 10);
        var receipt = new ObjectReceipt(target.acknowledged("original"), HASH);
        var other = new ObjectScope("other", "lake", "raw", "original", 1);
        var replaced = new ObjectScope("tenant", "lake", "raw", "original", 2);
        assertThatThrownBy(() -> store.claimScalarObject(SCOPE, path, target, HASH))
                .isInstanceOf(IllegalStateException.class);
        store.beginScalarArtifactWrite(intent);
        assertThatThrownBy(() -> store.claimScalarObject(other, path, target, HASH))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.claimScalarObject(SCOPE, path + "-other", target, HASH))
                .isInstanceOf(IllegalArgumentException.class);
        store.claimScalarObject(SCOPE, path, target, HASH);
        assertThatThrownBy(() -> open(source).claimScalarObject(SCOPE, path, target, HASH))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.markScalarArtifactDrained(intent)).isInstanceOf(MetastoreException.class);
        assertThatThrownBy(() -> store.recordScalarObject(replaced, path, receipt))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.recordScalarObject(SCOPE, path,
                new ObjectReceipt(receipt.object(), "f".repeat(64)))).isInstanceOf(IllegalStateException.class);
        store.recordScalarObject(SCOPE, path, receipt);
        open(source).recordScalarObject(SCOPE, path, receipt);
        assertThatThrownBy(() -> store.recordScalarObject(SCOPE, path,
                new ObjectReceipt(target.acknowledged("substitute"), HASH))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> store.requireScalarObject(replaced, path, false))
                .isInstanceOf(IllegalStateException.class);
        try (var connection = source.getConnection(); var mutate = connection.prepareStatement(
                "UPDATE scalar_index_object_revisions SET version_id='substitute' WHERE artifact_path=?")) {
            mutate.setString(1, path);
            assertThatThrownBy(mutate::executeUpdate).isInstanceOf(SQLException.class);
        }
        assertThat(store.requireScalarObject(SCOPE, path, false)).isEqualTo(receipt);
        store.markScalarArtifactDrained(intent);
        return receipt;
    }

    private static void deniedReclaim(JdbcIndexMetadataStore store, ScalarArtifactIntent intent) {
        assertThatThrownBy(() -> store.requireScalarObject(SCOPE, intent.artifactPath(), true))
                .isInstanceOf(IllegalStateException.class);
    }

    private static JdbcIndexMetadataStore open(DataSource source) {
        return new JdbcIndexMetadataStore(source, TableWriteAuthorityFixture.create()::requireCurrent);
    }

    private static IndexFileMapping mapping(ScalarArtifactIntent intent, String checksum) {
        return new IndexFileMapping(intent.indexId(), intent.dataFilePath(), intent.artifactPath(),
                1, 10, checksum, 0, "snapshot-0", 0, NOW, 0);
    }

    @Test
    void historicalReceiptsRemainTerminalWithoutFabricatingHandoff() throws Exception {
        verifyHistoricalUpgrade(SharedPostgresContainer.isolatedDataSource("scalar_upgrade"));
    }

    static void verifyHistoricalUpgrade(DataSource source) throws Exception {
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("409").load().migrate();
        verifyNormalReclamation(source, false);
        Flyway.configure().dataSource(source).locations("classpath:db/migration").target("410").load().migrate();
        try (var c = source.getConnection(); var query = c.createStatement()) {
            try (var rows = query.executeQuery("""
                    SELECT count(*) FROM scalar_index_object_revisions
                    WHERE released_at IS NOT NULL AND descriptor_ref IS NULL AND reclaim_reserved_at IS NULL
                    """)) {
                rows.next();
                assertThat(rows.getInt(1)).isEqualTo(2);
            }
            c.setAutoCommit(false);
            var revision = new ExactObjectRevision(StorageType.S3, "c".repeat(64),
                    "index/second.idx", "original", 10);
            assertThatThrownBy(() -> addDatasetMediaOwner(c, "old-retired-media", revision, "bucket", true))
                    .isInstanceOf(IllegalStateException.class);
            c.rollback();
        }
    }

    @Test
    void exactRetirementAndForeignMediaCustodySerialize() throws Exception {
        verifyScalarCustody(SharedPostgresContainer.migratedDataSource("scalar_media_held"), true, false);
        verifyScalarCustody(SharedPostgresContainer.migratedDataSource("scalar_media_late"), false, false);
        verifyScalarCustody(SharedPostgresContainer.migratedDataSource("scalar_media_rollback"), true, true);
        verifyScalarCustody(SharedPostgresContainer.migratedDataSource("scalar_reclaim_rollback"), false, true);
    }

    static void verifyScalarCustody(DataSource source, boolean foreignWins, boolean rollback) throws Exception {
        var store = open(source);
        String owner = UUID.randomUUID().toString();
        var claims = new JdbcIndexBuildClaimRepository(source);
        store.registerIndex(new IndexDescriptor("idx", "name", "lake", "raw", "events", List.of("value"),
                IndexType.HASH, Map.of(), IndexState.BUILDING, null, 0, "snapshot-0", null,
                NOW, NOW, "tenant").withSourceSchemaFingerprint("v2:" + "5".repeat(64)));
        assertThat(claims.tryClaim("idx", 0, owner, NOW)).isTrue();
        var mapped = new ScalarArtifactIntent("idx", 0, owner, "first", "oss://bucket/index/first.idx");
        var orphan = new ScalarArtifactIntent("idx", 0, owner, "second", "s3://bucket/index/second.idx");
        var first = reserveAndRecord(source, mapped, StorageType.OSS);
        var second = reserveAndRecord(source, orphan, StorageType.S3);
        assertThatThrownBy(() -> store.registerIndexFile(owner, mapping(mapped, "b".repeat(64))))
                .isInstanceOf(MetastoreException.class);
        store.registerIndexFile(owner, mapping(mapped, HASH));
        assertThat(claims.release("idx", 0, owner)).isTrue();
        assertThat(open(source).requireScalarObject(SCOPE, mapped.artifactPath(), false)).isEqualTo(first);
        deniedReclaim(store, mapped);
        deniedReclaim(store, orphan);
        assertThat(store.beginScalarArtifactReclaim(orphan)).isTrue();
        if (foreignWins) {
            try (var c = source.getConnection()) {
                c.setAutoCommit(false);
                addDatasetMediaOwner(c, "foreign-scalar-media", second.object(), "bucket", true);
                var executor = java.util.concurrent.Executors.newSingleThreadExecutor();
                try {
                    var pending = executor.submit(() -> store.reserveScalarObjectReclaim(
                            SCOPE, orphan.artifactPath(), second));
                    assertThatThrownBy(() -> pending.get(150, java.util.concurrent.TimeUnit.MILLISECONDS))
                            .isInstanceOf(java.util.concurrent.TimeoutException.class);
                    if (rollback) {
                        c.rollback();
                        pending.get(10, java.util.concurrent.TimeUnit.SECONDS);
                    } else {
                        c.commit();
                        assertThatThrownBy(() -> pending.get(10, java.util.concurrent.TimeUnit.SECONDS))
                                .hasCauseInstanceOf(IllegalStateException.class);
                    }
                } finally {
                    executor.shutdownNow();
                }
            }
            if (rollback) {
                store.completeScalarArtifactReclaim(orphan);
            } else {
                assertThatThrownBy(() -> store.reserveScalarObjectReclaim(SCOPE, orphan.artifactPath(), second))
                        .isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> store.completeScalarArtifactReclaim(orphan))
                        .isInstanceOf(MetastoreException.class);
            }
        } else {
            var wrong = new ObjectReceipt(second.object(), "f".repeat(64));
            assertThatThrownBy(() -> store.reserveScalarObjectReclaim(SCOPE, orphan.artifactPath(), wrong))
                    .isInstanceOf(IllegalStateException.class);
            try (var c = source.getConnection()) {
                c.setAutoCommit(false);
                addDatasetMediaOwner(c, "foreign-other-bucket", second.object(), "elsewhere", true);
                c.commit();
            }
            reserveWhileLatePinWaits(source, store, orphan, second, rollback);
            if (rollback) {
                assertThatThrownBy(() -> store.reserveScalarObjectReclaim(SCOPE, orphan.artifactPath(), second))
                        .isInstanceOf(IllegalStateException.class);
                return;
            }
            open(source).reserveScalarObjectReclaim(SCOPE, orphan.artifactPath(), second);
            try (var c = source.getConnection()) {
                c.setAutoCommit(false);
                assertThatThrownBy(() -> addDatasetMediaOwner(c, "late-media", second.object(), "bucket", true))
                        .isInstanceOf(IllegalStateException.class);
                c.rollback();
            }
            store.completeScalarArtifactReclaim(orphan);
            try (var c = source.getConnection()) {
                c.setAutoCommit(false);
                assertThatThrownBy(() -> addDatasetMediaOwner(c, "late-terminal", second.object(), null, true))
                        .isInstanceOf(IllegalStateException.class);
                c.rollback();
            }
        }
    }

    private static void reserveWhileLatePinWaits(DataSource source, JdbcIndexMetadataStore store,
            ScalarArtifactIntent intent, ObjectReceipt receipt, boolean rollback) throws Exception {
        // Only the fixture pauses the production UPDATE before commit, without replacing its authorization path.
        try (var gate = source.getConnection(); var control = gate.createStatement()) {
            control.execute("SELECT pg_advisory_lock(17003,410)");
            if (rollback) {
                control.execute("""
                        CREATE FUNCTION scalar_test_gate() RETURNS trigger LANGUAGE plpgsql AS $$
                        BEGIN
                            PERFORM pg_advisory_xact_lock(17003,410);
                            RAISE EXCEPTION 'forced fixture rollback';
                        END $$;
                        """);
            } else {
                control.execute("""
                        CREATE FUNCTION scalar_test_gate() RETURNS trigger LANGUAGE plpgsql AS $$
                        BEGIN
                            PERFORM pg_advisory_xact_lock(17003,410);
                            RETURN NEW;
                        END $$;
                        """);
            }
            control.execute("""
                    CREATE TRIGGER scalar_test_gate AFTER UPDATE OF reclaim_reserved_at
                        ON scalar_index_object_revisions FOR EACH ROW EXECUTE FUNCTION scalar_test_gate();
                    """);
            var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
            try {
                var reclaim = executor.submit(() -> store.reserveScalarObjectReclaim(
                        SCOPE, intent.artifactPath(), receipt));
                org.awaitility.Awaitility.await()
                        .atMost(java.time.Duration.ofSeconds(5))
                        .pollInterval(java.time.Duration.ofMillis(10))
                        .until(() -> {
                            try (var locks = control.executeQuery("""
                                    SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory'
                                        AND classid=17003 AND objid=410 AND NOT granted)
                                    """)) {
                                locks.next();
                                return locks.getBoolean(1);
                            }
                        });
                var incoming = executor.submit(() -> {
                    try (var c = source.getConnection()) {
                        c.setAutoCommit(false);
                        addDatasetMediaOwner(c, "reverse-media", receipt.object(), "bucket", true);
                        c.commit();
                    }
                    return true;
                });
                assertThatThrownBy(() -> incoming.get(150, java.util.concurrent.TimeUnit.MILLISECONDS))
                        .isInstanceOf(java.util.concurrent.TimeoutException.class);
                control.execute("SELECT pg_advisory_unlock(17003,410)");
                if (rollback) {
                    assertThatThrownBy(() -> reclaim.get(10, java.util.concurrent.TimeUnit.SECONDS))
                            .hasCauseInstanceOf(MetastoreException.class);
                    assertThat(incoming.get(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                } else {
                    reclaim.get(10, java.util.concurrent.TimeUnit.SECONDS);
                    assertThatThrownBy(() -> incoming.get(10, java.util.concurrent.TimeUnit.SECONDS))
                            .hasCauseInstanceOf(IllegalStateException.class);
                }
            } finally {
                control.execute("SELECT pg_advisory_unlock(17003,410)");
                executor.shutdownNow();
                control.execute("DROP TRIGGER scalar_test_gate ON scalar_index_object_revisions");
                control.execute("DROP FUNCTION scalar_test_gate()");
            }
        }
    }

    private static void addDatasetMediaOwner(Connection connection, String dataset,
            ExactObjectRevision revision, String bucket, boolean checkCustody) throws SQLException {
        var incarnation = java.util.UUID.randomUUID();
        if (bucket != null) {
            try (var profile = connection.prepareStatement("""
                    INSERT INTO storage_profile_definitions
                        (name,incarnation_id,revision,storage_type,bucket,object_prefix,endpoint,region,options)
                    VALUES(?, ?,1,'S3',?,'','https://stage.example','us-east-1','{}')
                    """)) {
                profile.setString(1, dataset);
                profile.setObject(2, incarnation);
                profile.setString(3, bucket);
                profile.executeUpdate();
            }
        }
        if (checkCustody) {
            var identity = new JdbcObjectVersionCustodyFence.ObjectVersion(
                    revision.provider().name(), revision.objectKey(), revision.versionId());
            JdbcObjectVersionCustodyFence.requireAvailable(connection,
                    List.of(new JdbcObjectVersionCustodyFence.VersionPin(incarnation, 1, identity)));
        }
        try (var version = connection.prepareStatement("""
                INSERT INTO training_dataset_versions
                    (tenant_id,catalog_name,schema_name,dataset_name,version,owner_principal,definition_json,
                     definition_sha256,normalized_plan,normalized_plan_sha256,split_kind,split_seed,created_at)
                VALUES('media-tenant','lake','ml',?,1,'owner',
                       '{"external_media":{"members":[{}]},"source_snapshots":{"lake.raw.labels":"1"}}',repeat('d',64),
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
                        'profileRevision',1,'object',jsonb_build_object('provider','S3','scopeSha256',repeat('f',64),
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

    private static void enrollDatasetMember(Connection connection, String dataset) throws SQLException {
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


}
