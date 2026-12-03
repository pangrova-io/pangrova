package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.FeatureSplitKind;
import org.pangrova.ai.control.feature.DatasetSourceHold;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.enums.TrainingDatasetReadState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.persistence.ai.postgresql.controlplane.AiInfrastructureStores;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.query.api.exception.ExecutionOwnerLostException;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.PolicySnapshot;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.TablePermission;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the real PostgreSQL query ownership fence in Training Dataset read transactions. */
class TrainingDatasetReadFenceIntegrationTest extends ContainerTestBase {
    private static final String SHA = "a".repeat(64);

    static DeferredAuthorizationScope protectedScope(String column, String target) {
        return new DeferredAuthorizationScope(List.of(new TablePermission(
                new QualifiedTableName("lake", "raw", "source"), Set.of(column), Privilege.SELECT,
                AuthorizedReadMode.SECURITY_TRANSFORMED,
                new PolicySnapshot(Optional.empty(), Map.of(column, Optional.empty()))),
                new TablePermission(new QualifiedTableName("lake", "ml", target), Set.of(), Privilege.ALTER,
                        AuthorizedReadMode.NONE, PolicySnapshot.empty())), Optional.empty());
    }

    @Test
    void predecessorDrainCannotAuthorizeNewReadOrActivateAStaleDispatch() throws Exception {
        verifyReadFence(MigratedPostgres.create());
    }

    static void verifyReadFence(DataSource dataSource) throws Exception {
        var authority = new GenerationTransactionAuthority() {
            @Override
            public AuthorizedDispatch authorize(java.sql.Connection c, String tenant, String job) {
                throw new AssertionError("No generic dispatch in read-fence fixture");
            }

            @Override
            public void requireCurrent(java.sql.Connection c,
                    org.pangrova.generation.api.job.GenerationDispatchSpec spec) {
                throw new AssertionError("No generic dispatch in read-fence fixture");
            }

            @Override
            public void requireCurrent(java.sql.Connection c, String tenant, String principal,
                    DeferredAuthorizationScope scope) {
                assertThat(tenant).isEqualTo("tenant-fence");
                assertThat(principal).isEqualTo("owner");
                assertThat(scope.permissions()).hasSize(2);
            }
        };
        var lifecycle = AiInfrastructureStores.trainingDatasets(dataSource, (c, job, dispatch, pages) -> {
            throw new AssertionError("Publication setup belongs to this test fixture");
        }, authority, new JdbcExecutionTransactionFence());
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        var id = new TrainingDatasetId("tenant-fence", "lake", "ml", "fenced_training");
        var key = new Key(id, 1);
        String json = """
                {"source_snapshots":{"lake.raw.source":"42"},"source_query":"SELECT label FROM lake.raw.source",
                 "schema":{"label":"BIGINT"},
                 "lineage":["lake.raw.source"],"retention_until_epoch_ms":1893456000000,"read_strategy":"MATERIALIZED"}
                """;
        byte[] schema = {1, 2, 3};
        var definition = new Definition(key, new Source("lake.raw.source", "42", "ICEBERG", "source-uuid",
                "file:/fixture", "schema-fingerprint"), List.of("label"), Base64.getEncoder().encodeToString(schema),
                Sha256Digests.sha256Hex(schema), now.plusSeconds(120), "training-fixture-pin",
                org.pangrova.ai.control.enums.TrainingDatasetReadStrategy.MATERIALIZED, SHA);
        var intent = new Intent("owner", protectedScope("label", "fenced_training"));
        var hold = new DatasetSourceHold(definition.source(), SHA, "exact-source-selection", definition.pinOwner());
        lifecycle.createWithSources(new TrainingDatasetVersion(id, 1, "owner", Map.of("lake.raw.source", "42"),
                Map.of(), null, new byte[]{1}, SHA, FeatureSplitKind.ALL, 0, "{\"kind\":\"ALL\"}",
                "{\"label\":\"BIGINT\"}", "[\"lake.raw.source\"]", json, SHA, now),
                definition, List.of(hold), false, now);
        lifecycle.reservePublication(key, intent, now);
        lifecycle.confirmSourceHold(key, intent, hold, ignored -> {}, now);
        // This is a fixture for the reader-side transaction only. Publication is
        // independently required to validate the actual generic build/manifest.
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("""
                    UPDATE training_dataset_lifecycle SET state='PUBLISHED',artifact_id='artifact',
                       generation='generation',job_id='job',storage_authority_bytes=decode('01','hex'),
                       manifest_sha256=repeat('a',64),manifest_schema_sha256=repeat('b',64),
                       manifest_row_count=10,manifest_object_count=1,manifest_total_bytes=100,
                       published_at=clock_timestamp()
                    WHERE tenant_id='tenant-fence'
                    """);
            statement.executeUpdate("""
                    INSERT INTO execution_anchor(execution_id,owner_id,owner_incarnation,fencing_token,
                        acquired_at,expires_at)
                    VALUES ('training-read-1','coordinator','old-incarnation',10,clock_timestamp(),
                        clock_timestamp()+interval '5 minutes'),
                    ('training-read-2','coordinator','current-incarnation',12,clock_timestamp(),
                        clock_timestamp()+interval '5 minutes')
                    """);
        }
        var stale = read(key, "training-read-1", "old-incarnation", 10, now);
        assertThat(lifecycle.prepareRead(stale, intent, now).state()).isEqualTo(TrainingDatasetReadState.PREPARING);
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("UPDATE execution_anchor SET owner_incarnation='new-incarnation',fencing_token=11 "
                    + "WHERE execution_id='training-read-1'");
        }
        assertThatThrownBy(() -> lifecycle.activateRead(stale, now)).isInstanceOf(ExecutionOwnerLostException.class);
        assertThat(lifecycle.findReadByExecution(stale.readId()).orElseThrow().state()).isEqualTo(TrainingDatasetReadState.PREPARING);
        // Whole-query absence must not become a materialized task drain.
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("DELETE FROM execution_anchor WHERE execution_id='training-read-1'");
        }
        assertThat(lifecycle.reconcileRetiredSnapshotReads(32, now)).isZero();
        assertThat(lifecycle.findReadByExecution(stale.readId()).orElseThrow().state()).isEqualTo(TrainingDatasetReadState.PREPARING);
        assertThat(lifecycle.recordDrained(stale, now)).isTrue();

        var active = read(key, "training-read-2", "current-incarnation", 12, now);
        lifecycle.prepareRead(active, intent, now);
        assertThat(lifecycle.activateRead(active, now)).isTrue();
        assertThat(lifecycle.requestClose(id.tenantId(), active.readId(), "owner", now).orElseThrow().state())
                .isEqualTo(TrainingDatasetReadState.CLOSING);
        assertThat(lifecycle.activateRead(active, now)).isFalse();
        lifecycle.retire(key, now);
        assertThatThrownBy(() -> lifecycle.prepareRead(active, intent, now))
                .hasMessageContaining("live published range");
        assertThat(lifecycle.claimSourceReleases(key, now.plusSeconds(121))).isEmpty();
        assertThat(lifecycle.recordDrained(active, now)).isTrue();
        assertThat(lifecycle.findRead(id.tenantId(), active.readId()).orElseThrow().state()).isEqualTo(TrainingDatasetReadState.DRAINED);
    }

    @Test
    void snapshotPublicationHasNoExportAndRetainsSourceUntilWholeQueryRetires() throws Exception {
        verifySnapshotReadFence(MigratedPostgres.create());
    }

    static void verifySnapshotReadFence(DataSource dataSource) throws Exception {
        var authority = new GenerationTransactionAuthority() {
            @Override public AuthorizedDispatch authorize(java.sql.Connection c, String tenant, String job) {
                throw new AssertionError("Snapshot publication must not create an export");
            }
            @Override public void requireCurrent(java.sql.Connection c,
                    org.pangrova.generation.api.job.GenerationDispatchSpec spec) {
                throw new AssertionError("Snapshot publication must not dispatch an export");
            }
            @Override public void requireCurrent(java.sql.Connection c, String tenant, String principal,
                    DeferredAuthorizationScope scope) {
                assertThat(tenant).isEqualTo("tenant-snapshot");
                assertThat(principal).isEqualTo("owner");
            }
        };
        var lifecycle = AiInfrastructureStores.trainingDatasets(dataSource, (c, job, dispatch, pages) -> {
            throw new AssertionError("Snapshot publication must not create an export job");
        }, authority, new JdbcExecutionTransactionFence());
        Instant now = Instant.ofEpochMilli(System.currentTimeMillis());
        var id = new TrainingDatasetId("tenant-snapshot", "lake", "ml", "reference");
        var key = new Key(id, 1);
        var mode = org.pangrova.ai.control.enums.TrainingDatasetReadStrategy.SNAPSHOT;
        byte[] schema = {1, 2, 3};
        var definition = new Definition(key, new Source("lake.raw.source", "42", "ICEBERG", "source-uuid",
                "file:/fixture", "schema-fingerprint"), List.of("id"), Base64.getEncoder().encodeToString(schema),
                Sha256Digests.sha256Hex(schema), now.plusSeconds(60), "snapshot-pin", mode, SHA);
        var intent = new Intent("owner", protectedScope("id", "reference"));
        String json = """
                {"source_snapshots":{"lake.raw.source":"42"},"source_query":"SELECT id FROM lake.raw.source",
                 "schema":{"id":"BIGINT"},"lineage":["lake.raw.source"],
                 "retention_until_epoch_ms":1893456000000,"read_strategy":"SNAPSHOT"}
                """;
        var logical = new TrainingDatasetVersion(id, 1, "owner", Map.of("lake.raw.source", "42"),
                Map.of(), null, new byte[]{1}, SHA, FeatureSplitKind.ALL, 0, "{\"kind\":\"ALL\"}",
                "{\"id\":\"BIGINT\"}", "[\"lake.raw.source\"]", json, SHA, now);
        var hold = new DatasetSourceHold(definition.source(), SHA, "exact-source-binding", definition.pinOwner());
        lifecycle.createWithSources(logical, definition, List.of(hold), false, now);
        lifecycle.reservePublication(key, intent, now);
        lifecycle.confirmSourceHold(key, intent, hold, ignored -> {}, now);
        String manifest = org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.snapshotManifestSha256(
                definition, logical, "owner",
                org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec.sha256(
                        intent.authorizationScope()), "exact-source-binding");
        var publication = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication(
                manifest, "exact-source-binding", now);
        assertThatThrownBy(() -> lifecycle.markSnapshotPublished(key,
                new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.SnapshotPublication(
                        "f".repeat(64), "exact-source-binding", now), intent, now))
                .hasMessageContaining("exact persisted definition");
        var published = lifecycle.markSnapshotPublished(key, publication, intent, now);
        assertThat(published.state().name()).isEqualTo("PUBLISHED");
        assertThat(published.export()).isEmpty();
        assertThat(published.published()).isEmpty();
        assertThat(published.snapshot()).contains(publication);

        String execution = "snapshot-read-1";
        try (var c = dataSource.getConnection(); var statement = c.createStatement()) {
            statement.executeUpdate("""
                    INSERT INTO execution_anchor(execution_id,owner_id,owner_incarnation,fencing_token,
                        acquired_at,expires_at)
                    VALUES ('snapshot-read-1','coordinator','incarnation',20,clock_timestamp(),
                        clock_timestamp()+interval '5 minutes')
                    """);
            statement.execute("SELECT reserve_tenant_query_slot('tenant-snapshot','snapshot-read-1',10,true)");
        }
        var request = ReadRequest.snapshot(key, manifest, "owner", execution, List.of("id"),
                "coordinator", "incarnation", 20, now.plusSeconds(30));
        var lease = lifecycle.prepareRead(request, intent, now);
        assertThat(lease.generation()).isNull();
        assertThat(lease.request().start()).isNull();
        assertThat(lease.request().workerId()).isNull();
        assertThat(lifecycle.activateRead(request, now)).isTrue();
        lifecycle.retire(key, now);
        assertThatThrownBy(() -> lifecycle.recordDrained(request, now)).hasMessageContaining("whole-query retirement");
        assertThat(lifecycle.reconcileSnapshotRead(request, now.plusSeconds(61))).isFalse();
        assertThat(lifecycle.claimSourceReleases(key, now.plusSeconds(61))).isEmpty();
        // A test-only partial ordinary retirement: an absent anchor is insufficient while the
        // real execution-bound tenant reservation remains. No per-task synthetic drain is used.
        try (var c = dataSource.getConnection(); var statement = c.createStatement()) {
            statement.executeUpdate("DELETE FROM execution_anchor WHERE execution_id='snapshot-read-1'");
        }
        assertThat(lifecycle.reconcileSnapshotRead(request, now.plusSeconds(61))).isFalse();
        assertThat(lifecycle.claimSourceReleases(key, now.plusSeconds(61))).isEmpty();
        try (var c = dataSource.getConnection(); var statement = c.createStatement()) {
            statement.execute("SELECT release_tenant_query_slot('snapshot-read-1','tenant-snapshot',true)");
        }
        assertThat(lifecycle.reconcileSnapshotRead(request, now.plusSeconds(61))).isTrue();
        assertThat(lifecycle.findReadByExecution(execution).orElseThrow().state()).isEqualTo(TrainingDatasetReadState.DRAINED);
        var release = lifecycle.claimSourceReleases(key, now.plusSeconds(61)).get(0);
        assertThat(lifecycle.acknowledgeSourceRelease(release, now.plusSeconds(61)).state().name())
                .isEqualTo("RETIRED");
        assertThat(lifecycle.artifactReclaimCandidates(key, 1, now.plusSeconds(61), java.util.Optional.empty())).isEmpty();
    }

    private static ReadRequest read(Key key, String id, String ownerIncarnation, long fence, Instant now) {
        return new ReadRequest(key, SHA, "owner", id, 0, 10, List.of("label"), "worker", "worker-incarnation",
                "coordinator", ownerIncarnation, fence, now.plusSeconds(60));
    }
}
