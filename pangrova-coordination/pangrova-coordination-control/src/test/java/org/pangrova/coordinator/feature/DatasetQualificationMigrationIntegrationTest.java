package org.pangrova.coordinator.feature;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.enums.TrainingDatasetReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.persistence.ai.postgresql.feature.JdbcFeatureCatalogStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.compile;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.createSource;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.logical;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.store;

/** Real pre-V193 scalar owner and lease survive the additive migration without private qualification backfill. */
class DatasetQualificationMigrationIntegrationTest extends ContainerTestBase {
    @TempDir Path warehouse;

    @Test
    void preservesPublicReadAndOriginalScalarRetentionAcrossV193Upgrade() throws Exception {
        verifyUpgrade(SharedPostgres.isolatedDataSource(), warehouse);
    }

    static void verifyUpgrade(DataSource db, Path warehouse) throws Exception {
        var before = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("192").load();
        before.migrate();
        assertThat(before.info().current().getVersion().getVersion()).isEqualTo("192");
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        try (var sdk = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            sdk.createNamespace(Namespace.of("raw"));
            var metadata = new IcebergMetadata(sdk, "lake");
            var context = new QuerySession("legacy-query-v193", Map.of(),
                    new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH), "tenant-a", Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            var session = SessionContextConverter.toConnectorSession(context, "lake", "raw");
            var selected = createSource(sdk, metadata, session, "a");
            var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of("warehouse", warehouse.toString()), "", Set.of("tenant-a"));
            insertLegacyCatalog(db, descriptor);
            String catalogSha = Sha256Digests.sha256Hex(CatalogExecutionBindingFactory.from(descriptor).toByteArray());
            var relation = compile(List.of(selected), "SELECT id FROM lake.raw.a");
            var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "legacy"), 1);
            var physical = DurableTabularExportPlanner.trainingOutputSchema(relation).toByteArray();
            var definition = new Definition(key, selected.source(), relation.outputNames(),
                    Base64.getEncoder().encodeToString(physical), Sha256Digests.sha256Hex(physical),
                    now.plusSeconds(120), SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("legacy-v193")).id(),
                    TrainingDatasetReadStrategy.SNAPSHOT, catalogSha);
            var logical = logical(key, Map.of(selected.source().id(), selected.source().snapshot()),
                    relation, "SELECT id FROM lake.raw.a", now, definition.retentionUntil());
            var permissions = new ArrayList<>(relation.requireReadPermissions());
            permissions.add(new TablePermission(new QualifiedTableName("lake", "ml", "legacy"),
                    Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty()));
            var intent = new Intent("owner", new DeferredAuthorizationScope(permissions, Optional.empty()));
            var lifecycle = store(db, intent, new JdbcExecutionTransactionFence());
            var hold = new DatasetSourceHold(selected.source(), catalogSha, selected.selection().sourceIdentity(),
                    definition.pinOwner());
            new JdbcFeatureCatalogStore(db).createTrainingDataset(logical);
            insertLegacyDefinition(db, definition, hold, now);
            reserveLegacyPublication(db, key, intent, now);
            var provider = metadata.getRetainedSnapshotPinProvider(session).orElseThrow();
            provider.pinRetainedSnapshot("lake", "raw", "a", hold.source().snapshot(),
                    SnapshotPinOwner.fromId(hold.owner()), selected.identity());
            provider.validateRetainedSnapshot("lake", "raw", "a", hold.source().snapshot(),
                    SnapshotPinOwner.fromId(hold.owner()), selected.identity());
            String manifest = TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, logical,
                    intent.principal(), DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope()),
                    hold.readIdentity());
            publishLegacySnapshot(db, key, new SnapshotPublication(manifest, hold.readIdentity(), now), now);
            var anchors = new JdbcExecutionAnchorStore(db);
            var anchor = anchors.tryAcquireLimitedQuery(context.queryId(), "coordinator", "legacy-process",
                    Duration.ofMinutes(2), context.tenantId(), 4).orElseThrow().anchor();
            var request = ReadRequest.snapshot(key, manifest, "owner", anchor.executionId(), definition.columns(),
                    anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(), now.plusSeconds(60));

            // Insert exactly the old lease row shape under its real ordinary query owner. A V192
            // binary could not write the future read_purpose or manufacture qualification evidence.
            insertLegacyRead(db, request, now);
            var upgraded = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("193").load();
            upgraded.migrate();
            assertThat(upgraded.info().current().getVersion().getVersion()).isEqualTo("193");
            requireLegacyPurpose(db, request);
            // Validate V193 in isolation, then let the current binary operate only on its current schema.
            var current = Flyway.configure().dataSource(db).locations("classpath:db/migration").load();
            current.migrate();
            current.validate();
            assertThat(current.migrate().migrationsExecuted).isZero();
            assertThat(lifecycle.findRead(context.tenantId(), request.readId()).orElseThrow().request())
                    .isEqualTo(request);
            assertThat(lifecycle.snapshotQualifications().findQualification(context.tenantId(), request.readId())).isEmpty();
            assertThat(lifecycle.activateRead(request, now)).isTrue();
            assertThat(lifecycle.findReadByExecution(request.readId()).orElseThrow().state()).isEqualTo(TrainingDatasetReadState.ACTIVE);
            lifecycle.retire(key, now);
            var expired = definition.retentionUntil().plusSeconds(1);
            assertThat(lifecycle.claimSourceReleases(key, expired)).isEmpty();
            assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
            assertThat(lifecycle.reconcileSnapshotRead(request, expired)).isTrue();
            var release = lifecycle.claimSourceReleases(key, expired).get(0);
            assertThat(release.hold()).isEqualTo(hold);
            provider.unpinRetainedSnapshot("lake", "raw", "a", hold.source().snapshot(),
                    SnapshotPinOwner.fromId(hold.owner()), selected.identity());
            assertThat(lifecycle.acknowledgeSourceRelease(release, expired).state()).isEqualTo(TrainingDatasetState.RETIRED);
            requireLegacyPurpose(db, request);
        }
    }

    // These are the actual prior schema shapes. The current binary intentionally has no fallback for missing
    // catalog deployment-use or Dataset qualification-purpose columns before their migrations.
    private static void insertLegacyCatalog(DataSource db, CatalogDescriptor descriptor) throws Exception {
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            for (String sql : List.of("""
                    INSERT INTO catalog_definitions(name,type,provider,state,properties,comment,
                        allowed_tenants,incarnation_id,revision) VALUES(?,?,?,?,?::jsonb,?,?::jsonb,?,?)
                    """, """
                    INSERT INTO catalog_descriptor_revisions(name,type,provider,state,properties,comment,
                        allowed_tenants,incarnation_id,revision) VALUES(?,?,?,?,?::jsonb,?,?::jsonb,?,?)
                    """)) {
                try (var insert = c.prepareStatement(sql)) {
                    insert.setString(1, descriptor.name());
                    insert.setString(2, descriptor.type().name());
                    insert.setString(3, descriptor.provider());
                    insert.setString(4, descriptor.state().name());
                    insert.setString(5, CanonicalJsonMapper.writeValueAsStringUnchecked(descriptor.properties()));
                    insert.setString(6, descriptor.comment());
                    insert.setString(7, CanonicalJsonMapper.writeValueAsStringUnchecked(descriptor.allowedTenants()));
                    insert.setString(8, descriptor.incarnationId());
                    insert.setLong(9, descriptor.revision());
                    assertThat(insert.executeUpdate()).isOne();
                }
            }
            c.commit();
        }
    }

    private static int bindLegacyKey(java.sql.PreparedStatement statement, Key key, int i)
            throws java.sql.SQLException {
        statement.setString(i++, key.id().tenantId());
        statement.setString(i++, key.id().catalogName());
        statement.setString(i++, key.id().schemaName());
        statement.setString(i++, key.id().datasetName());
        statement.setLong(i++, key.version());
        return i;
    }

    private static void insertLegacyDefinition(DataSource db, Definition definition, DatasetSourceHold hold,
            Instant now) throws Exception {
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            var source = definition.source();
            try (var insert = c.prepareStatement("""
                    INSERT INTO training_dataset_lifecycle(tenant_id,catalog_name,schema_name,dataset_name,version,
                        source_id,source_snapshot,source_format,source_uuid,source_location,source_schema_fingerprint,
                        source_catalog_sha256,read_strategy,columns_json,output_schema_bytes,output_schema_sha256,
                        retention_until,pin_owner,updated_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?::jsonb,?,?,?,?,?)
                    """)) {
                int i = bindLegacyKey(insert, definition.key(), 1);
                insert.setString(i++, source.id());
                insert.setString(i++, source.snapshot());
                insert.setString(i++, source.format());
                insert.setString(i++, source.uuid());
                insert.setString(i++, source.location());
                insert.setString(i++, source.schemaFingerprint());
                insert.setString(i++, definition.sourceCatalogSha256());
                insert.setString(i++, definition.strategy().name());
                insert.setString(i++, CanonicalJsonMapper.writeValueAsStringUnchecked(definition.columns()));
                insert.setBytes(i++, Base64.getDecoder().decode(definition.outputSchemaBase64()));
                insert.setString(i++, definition.outputSchemaSha256());
                insert.setTimestamp(i++, Timestamp.from(definition.retentionUntil()));
                insert.setString(i++, definition.pinOwner());
                insert.setTimestamp(i, Timestamp.from(now));
                assertThat(insert.executeUpdate()).isOne();
            }
            try (var member = c.prepareStatement("""
                    INSERT INTO dataset_source_retention_members(tenant_id,catalog_name,schema_name,dataset_name,
                        version,ordinal,source_id,source_snapshot,source_format,source_uuid,source_location,
                        source_schema_fingerprint,source_catalog_sha256,source_identity,pin_owner,pin_state)
                    VALUES(?,?,?,?,?,0,?,?,?,?,?,?,?,?,?,'ABSENT')
                    """)) {
                int i = bindLegacyKey(member, definition.key(), 1);
                member.setString(i++, source.id());
                member.setString(i++, source.snapshot());
                member.setString(i++, source.format());
                member.setString(i++, source.uuid());
                member.setString(i++, source.location());
                member.setString(i++, source.schemaFingerprint());
                member.setString(i++, hold.catalogSha256());
                member.setString(i++, hold.readIdentity());
                member.setString(i, hold.owner());
                assertThat(member.executeUpdate()).isOne();
            }
            c.commit();
        }
    }

    private static void reserveLegacyPublication(DataSource db, Key key, Intent intent, Instant now)
            throws Exception {
        try (var c = db.getConnection(); var update = c.prepareStatement("""
                UPDATE training_dataset_lifecycle SET state='PUBLISHING',pin_state='INTENDED',
                    publication_principal=?,authorization_scope_bytes=?,updated_at=?
                WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND dataset_name=? AND version=?
                """)) {
            update.setString(1, intent.principal());
            update.setBytes(2, DeferredAuthorizationScopeCodec.encode(intent.authorizationScope()));
            update.setTimestamp(3, Timestamp.from(now));
            bindLegacyKey(update, key, 4);
            assertThat(update.executeUpdate()).isOne();
        }
    }

    private static void publishLegacySnapshot(DataSource db, Key key, SnapshotPublication publication, Instant now)
            throws Exception {
        try (var c = db.getConnection(); var update = c.prepareStatement("""
                UPDATE training_dataset_lifecycle SET state='PUBLISHED',pin_state='PINNED',
                    snapshot_manifest_sha256=?,snapshot_source_identity=?,snapshot_published_at=?,updated_at=?
                WHERE tenant_id=? AND catalog_name=? AND schema_name=? AND dataset_name=? AND version=?
                """)) {
            update.setString(1, publication.manifestSha256());
            update.setString(2, publication.sourceReadIdentity());
            update.setTimestamp(3, Timestamp.from(publication.publishedAt()));
            update.setTimestamp(4, Timestamp.from(now));
            bindLegacyKey(update, key, 5);
            assertThat(update.executeUpdate()).isOne();
        }
    }

    private static void insertLegacyRead(DataSource db, ReadRequest request, Instant now) throws Exception {
        try (var connection = db.getConnection(); var insert = connection.prepareStatement("""
                INSERT INTO training_dataset_read_leases(tenant_id,read_id,catalog_name,schema_name,dataset_name,version,
                    read_strategy,manifest_sha256,principal,projection_json,owner_id,owner_incarnation,owner_fence,
                    expires_at,created_at,updated_at)
                VALUES(?,?,?,?,?,?,'SNAPSHOT',?,?,?::jsonb,?,?,?,?,?,?)
                """)) {
            int i = 1;
            var key = request.key();
            insert.setString(i++, key.id().tenantId());
            insert.setString(i++, request.readId());
            insert.setString(i++, key.id().catalogName());
            insert.setString(i++, key.id().schemaName());
            insert.setString(i++, key.id().datasetName());
            insert.setLong(i++, key.version());
            insert.setString(i++, request.manifestSha256());
            insert.setString(i++, request.principal());
            insert.setString(i++, CanonicalJsonMapper.writeValueAsStringUnchecked(request.columns()));
            insert.setString(i++, request.ownerId());
            insert.setString(i++, request.ownerIncarnation());
            insert.setLong(i++, request.ownerFence());
            insert.setTimestamp(i++, Timestamp.from(request.expiresAt()));
            insert.setTimestamp(i++, Timestamp.from(now));
            insert.setTimestamp(i, Timestamp.from(now));
            assertThat(insert.executeUpdate()).isOne();
        }
    }

    private static void requireLegacyPurpose(DataSource db, ReadRequest request) throws Exception {
        try (var connection = db.getConnection(); var select = connection.prepareStatement(
                "SELECT read_purpose,qualification_manifest_sha256 FROM training_dataset_read_leases WHERE read_id=?")) {
            select.setString(1, request.readId());
            try (var rows = select.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("PUBLIC");
                assertThat(rows.getString(2)).isNull();
            }
            try (var count = connection.createStatement();
                    var rows = count.executeQuery("SELECT count(*) FROM dataset_snapshot_qualifications")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isZero();
            }
        }
    }
}
