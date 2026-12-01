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
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.PinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadStrategy;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.State;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.index.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore;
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
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.compile;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.createSource;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.logical;
import static org.pangrova.coordinator.feature.DatasetRetainedSourceAuthorityIntegrationTest.store;

/** Real PostgreSQL execution/tenant retirement and an actual retained Iceberg snapshot. */
class DatasetPublicReadRecoveryIntegrationTest extends ContainerTestBase {
    private static final String SQL = "SELECT id FROM lake.raw.a";
    private static final String CATALOG_SHA = "a".repeat(64);
    @TempDir Path warehouse;

    @Test
    void recoversOnlyActuallyRetiredPublicReadsWithoutRetiringTheDataset() throws Exception {
        verify(MigratedPostgres.create(), warehouse);
    }

    @Test
    void livePublicReadReceiptsSurviveV198Upgrade() throws Exception {
        verifyUpgrade(SharedPostgres.isolatedDataSource(), warehouse);
    }

    static void verifyUpgrade(DataSource db, Path warehouse) throws Exception {
        var before = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("197").load();
        assertThat(before.migrate().migrationsExecuted).isEqualTo(183);
        verify(db, warehouse, () -> {
            assertThat(receiptCount(db)).isEqualTo(6);
            assertThat(recoveryIndex(db)).isEmpty();
            var upgraded = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("198").load();
            assertThat(upgraded.migrate().migrationsExecuted).isOne();
            upgraded.validate();
            assertThat(upgraded.info().current().getVersion().getVersion()).isEqualTo("198");
            assertThat(upgraded.migrate().migrationsExecuted).isZero();
            assertThat(receiptCount(db)).isEqualTo(6);
            assertThat(recoveryIndex(db)).hasValueSatisfying(index ->
                    assertThat(index).contains("updated_at, read_id", "PUBLIC", "SNAPSHOT", "DRAINED"));
            // Keep the historical index/row-shape proof distinct from the current execution-retirement contract.
            var current = Flyway.configure().dataSource(db).locations("classpath:db/migration").load();
            current.migrate();
            current.validate();
            assertThat(current.migrate().migrationsExecuted).isZero();
            assertThat(receiptCount(db)).isEqualTo(6);
        });
    }

    private static long receiptCount(DataSource db) {
        try (var connection = db.getConnection(); var sql = connection.createStatement();
             var rows = sql.executeQuery("SELECT count(*) FROM training_dataset_read_leases")) {
            if (!rows.next()) throw new IllegalStateException("Missing read receipt count");
            return rows.getLong(1);
        } catch (SQLException failure) {
            throw new IllegalStateException("Could not inspect live read receipts", failure);
        }
    }

    private static Optional<String> recoveryIndex(DataSource db) {
        try (var connection = db.getConnection(); var sql = connection.createStatement();
             var rows = sql.executeQuery("SELECT indexdef FROM pg_indexes WHERE schemaname=current_schema()"
                     + " AND indexname='idx_training_dataset_snapshot_read_recovery'")) {
            return rows.next() ? Optional.of(rows.getString(1)) : Optional.empty();
        } catch (SQLException failure) {
            throw new IllegalStateException("Could not inspect recovery index", failure);
        }
    }

    static void verify(DataSource db, Path warehouse) throws Exception {
        verify(db, warehouse, () -> { });
    }

    // The Docker-free migration oracle also exercises a V197 live-read
    // cohort through the actual V198 upgrade before recovery begins.
    static void verify(DataSource db, Path warehouse, Runnable beforeRecovery) throws Exception {
        try (var sdk = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            sdk.createNamespace(Namespace.of("raw"));
            var metadata = new IcebergMetadata(sdk, "lake");
            var context = new QuerySession("recovery-metadata", Map.of(),
                    new UserIdentity("owner", Set.of(), Map.of(), Instant.EPOCH), "tenant-a", Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture());
            var session = SessionContextConverter.toConnectorSession(context, "lake", "raw");
            var selected = createSource(sdk, metadata, session, "a");
            var provider = metadata.getRetainedSnapshotPinProvider(session).orElseThrow();
            var now = Instant.ofEpochMilli(System.currentTimeMillis());
            var cohort = publish(db, selected, provider, now);
            var anchors = new JdbcExecutionAnchorStore(db);
            var live = recoverReads(db, anchors, cohort, now, beforeRecovery);
            provider.validateRetainedSnapshot("lake", "raw", "a", selected.source().snapshot(),
                    SnapshotPinOwner.fromId(cohort.definition().pinOwner()), selected.identity());
            assertThat(cohort.store().find(cohort.key()).orElseThrow().state()).isEqualTo(State.PUBLISHED);
            finishExactRetirement(anchors, cohort, live, now.plusSeconds(12), provider);
        }
    }

    private record Cohort(JdbcTrainingDatasetLifecycleStore store, Key key, Definition definition, Intent intent,
                          String manifest, DatasetRetainedSourceAuthorityIntegrationTest.Selected selected) {}

    private record Admitted(ReadRequest request, ExecutionAnchor owner, ReadState state) {}

    private static Cohort publish(DataSource db, DatasetRetainedSourceAuthorityIntegrationTest.Selected selected,
            SnapshotPinProvider provider, Instant now) {
        var relation = compile(List.of(selected), SQL);
        var key = new Key(new TrainingDatasetId("tenant-a", "lake", "ml", "read_recovery"), 1);
        byte[] schema = DurableTabularExportPlanner.trainingOutputSchema(relation).toByteArray();
        var definition = new Definition(key, selected.source(), relation.outputNames(),
                Base64.getEncoder().encodeToString(schema), Sha256Digests.sha256Hex(schema), now.plusSeconds(120),
                SnapshotPinOwner.forTrainingDataset(Sha256Digests.sha256Hex("read_recovery")).id(),
                ReadStrategy.SNAPSHOT, CATALOG_SHA);
        var hold = new DatasetSourceHold(selected.source(), CATALOG_SHA,
                selected.selection().sourceIdentity(), definition.pinOwner());
        var version = logical(key, Map.of(selected.source().id(), selected.source().snapshot()),
                relation, SQL, now, definition.retentionUntil());
        var permissions = new ArrayList<>(relation.requireReadPermissions());
        permissions.add(new TablePermission(new QualifiedTableName("lake", "ml", "read_recovery"),
                Set.of(), Privilege.ALTER, AuthorizedReadMode.NONE, PolicySnapshot.empty()));
        var intent = new Intent("owner", new DeferredAuthorizationScope(permissions, Optional.empty()));
        var store = store(db, intent, new JdbcExecutionTransactionFence());
        store.createWithSources(version, definition, List.of(hold), false, now);
        store.reservePublication(key, intent, now);
        store.confirmSourceHold(key, intent, hold, member ->
                provider.pinRetainedSnapshot("lake", "raw", "a", member.source().snapshot(),
                        SnapshotPinOwner.fromId(member.owner()), selected.identity()), now);
        String manifest = TrainingDatasetLifecycleStore.snapshotManifestSha256(definition, version, intent.principal(),
                DeferredAuthorizationScopeCodec.sha256(intent.authorizationScope()), hold.readIdentity());
        var published = store.markSnapshotPublished(key,
                new SnapshotPublication(manifest, hold.readIdentity(), now), intent, now);
        assertThat(published.state()).isEqualTo(State.PUBLISHED);
        assertThat(published.pinState()).isEqualTo(PinState.PINNED);
        return new Cohort(store, key, definition, intent, manifest, selected);
    }

    private static Admitted admit(JdbcExecutionAnchorStore anchors, Cohort cohort, Instant now,
            ReadState state, boolean limited, Duration readLifetime) {
        String readId = UUID.randomUUID().toString();
        var owner = (limited
                ? anchors.tryAcquireLimitedQuery(readId, "previous-coordinator", "old-process",
                        Duration.ofMinutes(2), cohort.key().id().tenantId(), 16)
                : anchors.tryAcquireQuery(readId, "previous-coordinator", "old-process",
                        Duration.ofMinutes(2), cohort.key().id().tenantId())).orElseThrow().anchor();
        var request = ReadRequest.snapshot(cohort.key(), cohort.manifest(), cohort.intent().principal(), readId,
                cohort.definition().columns(), owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(),
                now.plus(readLifetime));
        assertThat(cohort.store().prepareRead(request, cohort.intent(), now).state()).isEqualTo(ReadState.PREPARING);
        if (state != ReadState.PREPARING) assertThat(cohort.store().activateRead(request, now)).isTrue();
        if (state == ReadState.CLOSING) {
            assertThat(cohort.store().requestClose(cohort.key().id().tenantId(), readId, cohort.intent().principal(),
                    now).orElseThrow().state()).isEqualTo(ReadState.CLOSING);
        }
        return new Admitted(request, owner, state);
    }

    private static Admitted recoverReads(DataSource db, JdbcExecutionAnchorStore anchors, Cohort cohort,
            Instant now, Runnable beforeRecovery) throws Exception {
        var first = admit(anchors, cohort, now, ReadState.ACTIVE, true, Duration.ofSeconds(30));
        var second = admit(anchors, cohort, now.plusMillis(1), ReadState.PREPARING, true, Duration.ofSeconds(30));
        var third = admit(anchors, cohort, now.plusMillis(2), ReadState.CLOSING, true, Duration.ofSeconds(30));
        // Standalone/legacy query admission without a durable tenant bound slot is still legitimate.
        var legacy = admit(anchors, cohort, now.plusMillis(3), ReadState.ACTIVE, false, Duration.ofSeconds(30));
        var live = admit(anchors, cohort, now.plusMillis(4), ReadState.ACTIVE, true, Duration.ofSeconds(1));
        var slotOnly = admit(anchors, cohort, now.plusMillis(5), ReadState.CLOSING, true, Duration.ofSeconds(30));
        // The historical upgrade observes all six live receipts before current retirement SQL is invoked.
        beforeRecovery.run();
        for (var former : List.of(first, second, third, legacy)) {
            assertThat(anchors.releaseLocallyDrainedQuery(former.owner())).isTrue();
            assertThat(anchors.isQueryRetired(former.request().readId())).isTrue();
            assertState(cohort.store(), former, former.state());
        }
        // Deliberately model a test-only partial retirement, as the original
        // read fence regression does: a real bound slot survives anchor removal.
        removeAnchorOnly(db, slotOnly.request().readId());
        assertThat(anchors.isQueryRetired(slotOnly.request().readId())).isFalse();
        var restarted = store(db, cohort.intent(), new JdbcExecutionTransactionFence());
        Instant sweep = now.plusSeconds(5);
        assertThatThrownBy(() -> restarted.reconcileRetiredSnapshotReads(0, sweep))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> restarted.reconcileRetiredSnapshotReads(257, sweep))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(restarted.reconcileRetiredSnapshotReads(1, sweep)).isOne();
        assertState(restarted, first, ReadState.DRAINED);
        assertState(restarted, second, ReadState.PREPARING);
        assertThat(restarted.reconcileRetiredSnapshotReads(2, sweep)).isEqualTo(2);
        assertState(restarted, second, ReadState.DRAINED);
        assertState(restarted, third, ReadState.DRAINED);
        assertThat(restarted.reconcileRetiredSnapshotReads(1, sweep)).isOne();
        assertState(restarted, legacy, ReadState.DRAINED);
        assertThat(restarted.reconcileRetiredSnapshotReads(32, sweep)).isZero();
        assertState(restarted, live, ReadState.ACTIVE);
        assertState(restarted, slotOnly, ReadState.CLOSING);
        releaseResidualSlot(db, slotOnly.request().readId(), cohort.key().id().tenantId());
        assertThat(anchors.isQueryRetired(slotOnly.request().readId())).isTrue();
        assertThat(restarted.reconcileRetiredSnapshotReads(32, sweep)).isOne();
        assertState(restarted, slotOnly, ReadState.DRAINED);
        verifyConcurrentRecovery(anchors, cohort, restarted, now.plusSeconds(6));
        assertThat(restarted.find(cohort.key()).orElseThrow().pinState()).isEqualTo(PinState.PINNED);
        return live;
    }

    private static void verifyConcurrentRecovery(JdbcExecutionAnchorStore anchors, Cohort cohort,
            JdbcTrainingDatasetLifecycleStore restarted, Instant now) throws Exception {
        var first = admit(anchors, cohort, now.plusMillis(6), ReadState.ACTIVE, true, Duration.ofSeconds(30));
        var second = admit(anchors, cohort, now.plusMillis(7), ReadState.ACTIVE, true, Duration.ofSeconds(30));
        for (var retired : List.of(first, second)) {
            assertThat(anchors.releaseLocallyDrainedQuery(retired.owner())).isTrue();
        }
        var workers = ManagedExecutorFactory.newFixedThreadPool("dataset-recovery-peer", 2);
        var start = new CountDownLatch(1);
        try {
            var a = workers.submit(() -> {
                assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                return cohort.store().reconcileRetiredSnapshotReads(1, now.plusSeconds(5));
            });
            var b = workers.submit(() -> {
                assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                return restarted.reconcileRetiredSnapshotReads(1, now.plusSeconds(5));
            });
            start.countDown();
            assertThat(a.get(10, TimeUnit.SECONDS)).isOne();
            assertThat(b.get(10, TimeUnit.SECONDS)).isOne();
            restarted.reconcileRetiredSnapshotReads(32, now.plusSeconds(5));
            assertState(restarted, first, ReadState.DRAINED);
            assertState(restarted, second, ReadState.DRAINED);
            assertThat(restarted.reconcileRetiredSnapshotReads(32, now.plusSeconds(5))).isZero();
        } finally {
            start.countDown();
            workers.shutdown();
            assertThat(workers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static void finishExactRetirement(JdbcExecutionAnchorStore anchors, Cohort cohort, Admitted live,
            Instant now, SnapshotPinProvider provider) {
        var expiration = cohort.definition().retentionUntil().plusSeconds(1);
        cohort.store().retire(cohort.key(), now);
        assertThat(cohort.store().claimSourceReleases(cohort.key(), expiration)).isEmpty();
        assertThat(anchors.releaseLocallyDrainedQuery(live.owner())).isTrue();
        assertThat(cohort.store().reconcileRetiredSnapshotReads(32, expiration)).isOne();
        assertState(cohort.store(), live, ReadState.DRAINED);
        var release = cohort.store().claimSourceReleases(cohort.key(), expiration).get(0);
        var source = cohort.selected();
        provider.unpinRetainedSnapshot("lake", "raw", "a", source.source().snapshot(),
                SnapshotPinOwner.fromId(release.hold().owner()), source.identity());
        cohort.store().acknowledgeSourceRelease(release, expiration);
        assertThat(cohort.store().finishRetirement(cohort.key(), expiration).state()).isEqualTo(State.RETIRED);
    }

    private static void assertState(JdbcTrainingDatasetLifecycleStore store, Admitted read, ReadState state) {
        var receipt = store.findRead(read.request().key().id().tenantId(), read.request().readId()).orElseThrow();
        assertThat(receipt.request()).isEqualTo(read.request());
        assertThat(receipt.state()).isEqualTo(state);
    }

    private static void removeAnchorOnly(DataSource db, String readId) throws Exception {
        try (var connection = db.getConnection();
             var statement = connection.prepareStatement("DELETE FROM execution_anchor WHERE execution_id=?")) {
            statement.setString(1, readId);
            assertThat(statement.executeUpdate()).isOne();
        }
    }

    private static void releaseResidualSlot(DataSource db, String readId, String tenant) throws Exception {
        try (var connection = db.getConnection();
             var statement = connection.prepareStatement("SELECT release_tenant_query_slot(?,?,true)")) {
            statement.setString(1, readId);
            statement.setString(2, tenant);
            statement.execute();
        }
    }
}
