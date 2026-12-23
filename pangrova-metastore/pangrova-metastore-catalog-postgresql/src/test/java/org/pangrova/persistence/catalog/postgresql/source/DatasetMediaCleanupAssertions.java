package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Original Dataset publication and physical source reclamation must agree on immutable held versions. */
final class DatasetMediaCleanupAssertions {
    private DatasetMediaCleanupAssertions() {}

    static void verifyInitialCleanupRequiresNoMediaHold(Connection connection,
            SourcePublicationReservation reservation, SourceObjectPage.ObjectReference sidecar) throws SQLException {
        var isolated = connection.setSavepoint();
        try {
            var selected = JdbcSourceRevisionReceipts.derive(reservation, sidecar).orElseThrow();
            addDatasetMediaOwner(connection, "first-media", selected, "bucket");
            assertThat(JdbcSourceObjectCleanup.reserve(connection, reservation, true)).isEmpty();
            try (var query = connection.createStatement();
                    var rows = query.executeQuery("SELECT count(*) FROM managed_source_cleanup_batches")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).isZero();
            }
        } finally {
            connection.rollback(isolated);
        }
    }

    static void verifyCleanupReplayRequiresNoMediaHold(Connection connection,
            SourcePublicationReservation reservation, SourceCleanupBatch batch) throws SQLException {
        var selected = batch.exactRevisions().get(0);
        var previous = new ExactObjectRevision(selected.provider(), selected.scopeSha256(), selected.objectKey(),
                "different-version", selected.sizeBytes());
        addDatasetMediaOwner(connection, "another-version", previous, "bucket");
        assertThat(JdbcSourceObjectCleanup.reserve(connection, reservation, true)).isPresent();
        addDatasetMediaOwner(connection, "unknown-profile", selected, null);
        assertThat(JdbcSourceObjectCleanup.reserve(connection, reservation, true)).isEmpty();
        try (var release = connection.createStatement()) {
            release.executeUpdate("UPDATE training_dataset_lifecycle SET state='RETIRING' "
                    + "WHERE dataset_name='unknown-profile'");
            assertThat(JdbcSourceObjectCleanup.reserve(connection, reservation, true)).isEmpty();
            release.executeUpdate("""
                    UPDATE dataset_source_retention_members SET pin_state='RELEASING',
                        release_claim_id=gen_random_uuid(),release_claimed_at=clock_timestamp(),
                        release_action='UNPIN_CONFIRMED' WHERE dataset_name='unknown-profile'
                    """);
            release.executeUpdate("UPDATE training_dataset_lifecycle SET pin_state='RELEASING' "
                    + "WHERE dataset_name='unknown-profile'");
            assertThat(JdbcSourceObjectCleanup.reserve(connection, reservation, true)).isEmpty();
            release.executeUpdate("""
                    UPDATE dataset_source_retention_members SET pin_state='RELEASED',
                        release_ack_at=clock_timestamp() WHERE dataset_name='unknown-profile'
                    """);
            release.executeUpdate("UPDATE training_dataset_lifecycle SET state='RETIRED',pin_state='RELEASED' "
                    + "WHERE dataset_name='unknown-profile'");
        }
        assertThat(JdbcSourceObjectCleanup.reserve(connection, reservation, true).orElseThrow().cleanupId())
                .isEqualTo(batch.cleanupId());
    }

    private static void addDatasetMediaOwner(Connection connection, String dataset,
            ExactObjectRevision revision, String bucket) throws SQLException {
        addDatasetMediaOwner(connection, dataset, revision, bucket, false);
    }

    static void addDatasetMediaOwner(Connection connection, String dataset,
            ExactObjectRevision revision, String bucket, boolean checkCustody) throws SQLException {
        var incarnation = UUID.randomUUID();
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
            for (var action : List.of(member, intentMember, intentOwner, pinMember, pinOwner)) {
                action.setString(1, dataset);
                assertThat(action.executeUpdate()).isOne();
            }
        }
    }
}
