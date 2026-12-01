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
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.State;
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
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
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
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture());
            var session = SessionContextConverter.toConnectorSession(context, "lake", "raw");
            var selected = createSource(sdk, metadata, session, "a");
            var descriptor = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "iceberg", CatalogState.ACTIVE,
                    Map.of("warehouse", warehouse.toString()), "", Set.of("tenant-a"));
            new PostgresCatalogDeploymentRepository(db).saveCatalogDescriptor(descriptor);
            String catalogSha = Sha256Digests.sha256Hex(CatalogExecutionBindingFactory.from(descriptor).toByteArray());
            var relation = compile(List.of(selected), "SELECT id FROM lake.raw.a");
            var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "legacy"), 1);
            var physical = DurableTabularExportPlanner.trainingOutputSchema(relation).toByteArray();
            var definition = new Definition(key, selected.source(), relation.outputNames(),
                    Base64.getEncoder().encodeToString(physical), Sha256Digests.sha256Hex(physical),
                    now.plusSeconds(120), SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("legacy-v193")).id(),
                    ReadStrategy.SNAPSHOT, catalogSha);
            var logical = logical(key, Map.of(selected.source().id(), selected.source().snapshot()),
                    relation, "SELECT id FROM lake.raw.a", now, definition.retentionUntil());
            var permissions = new ArrayList<>(relation.requireReadPermissions());
            permissions.add(new TablePermission(new QualifiedTableName("lake", "ml", "legacy"),
                    Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty()));
            var intent = new Intent("owner", new DeferredAuthorizationScope(permissions, Optional.empty()));
            var lifecycle = store(db, intent, new JdbcExecutionTransactionFence());
            var hold = new DatasetSourceHold(selected.source(), catalogSha, selected.selection().sourceIdentity(),
                    definition.pinOwner());
            lifecycle.createWithSources(logical, definition, List.of(hold), false, now);
            lifecycle.reservePublication(key, intent, now);
            var provider = metadata.getRetainedSnapshotPinProvider(session).orElseThrow();
            lifecycle.confirmSourceHold(key, intent, hold, actual -> provider.pinRetainedSnapshot("lake", "raw", "a",
                    actual.source().snapshot(), SnapshotPinOwner.fromId(actual.owner()), selected.identity()), now);
            String manifest = TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, logical,
                    intent.principal(), DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope()),
                    hold.readIdentity());
            lifecycle.markSnapshotPublished(key, new SnapshotPublication(manifest, hold.readIdentity(), now), intent, now);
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
            assertThat(lifecycle.findReadByExecution(request.readId()).orElseThrow().state()).isEqualTo(ReadState.ACTIVE);
            lifecycle.retire(key, now);
            var expired = definition.retentionUntil().plusSeconds(1);
            assertThat(lifecycle.claimSourceReleases(key, expired)).isEmpty();
            assertThat(anchors.releaseLocallyDrainedQuery(anchor)).isTrue();
            assertThat(lifecycle.reconcileSnapshotRead(request, expired)).isTrue();
            var release = lifecycle.claimSourceReleases(key, expired).get(0);
            assertThat(release.hold()).isEqualTo(hold);
            provider.unpinRetainedSnapshot("lake", "raw", "a", hold.source().snapshot(),
                    SnapshotPinOwner.fromId(hold.owner()), selected.identity());
            assertThat(lifecycle.acknowledgeSourceRelease(release, expired).state()).isEqualTo(State.RETIRED);
            requireLegacyPurpose(db, request);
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
