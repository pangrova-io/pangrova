package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.enums.FeatureSplitKind;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetId;
import org.pangrova.ai.control.feature.FeatureCatalogStore.TrainingDatasetVersion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Definition;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Intent;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadRequest;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ReadState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Source;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.persistence.ai.postgresql.controlplane.AiInfrastructureStores;
import org.pangrova.persistence.jdbc.api.generation.GenerationTransactionAuthority;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.query.api.exception.ExecutionOwnerLostException;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the real PostgreSQL query ownership fence in Training Dataset read transactions. */
class TrainingDatasetReadFenceIntegrationTest extends ContainerTestBase {
    private static final String SHA = "a".repeat(64);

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
                 "feature_versions":{},"label":"label","split":{"kind":"ALL"},"schema":{"label":"BIGINT"},
                 "lineage":["lake.raw.source"],"retention_until_epoch_ms":1893456000000}
                """;
        byte[] schema = {1,2,3};
        var definition = new Definition(key, new Source("lake.raw.source", "42", "ICEBERG", "source-uuid",
                "file:/fixture", "schema-fingerprint"), List.of("label"), Base64.getEncoder().encodeToString(schema),
                Sha256Digests.sha256Hex(schema), now.plusSeconds(120), "training-fixture-pin");
        var intent = new Intent("owner", DeferredAuthorizationScope.raw(
                new QualifiedTableName("lake", "raw", "source"), Set.of("label"),
                new QualifiedTableName("lake", "ml", "fenced_training")));
        lifecycle.create(new TrainingDatasetVersion(id, 1, "owner", Map.of("lake.raw.source", "42"),
                Map.of(), "label", new byte[]{1}, SHA, FeatureSplitKind.ALL, 0, "{\"kind\":\"ALL\"}",
                "{\"label\":\"BIGINT\"}", "[\"lake.raw.source\"]", json, SHA, now),
                definition, false, now);
        lifecycle.reservePublication(key, intent, now);
        lifecycle.markPinned(key, intent, ignored -> {}, now);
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
        assertThat(lifecycle.prepareRead(stale, intent, now).state()).isEqualTo(ReadState.PREPARING);
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            statement.executeUpdate("UPDATE execution_anchor SET owner_incarnation='new-incarnation',fencing_token=11 "
                    + "WHERE execution_id='training-read-1'");
        }
        assertThatThrownBy(() -> lifecycle.activateRead(stale, now)).isInstanceOf(ExecutionOwnerLostException.class);
        assertThat(lifecycle.findReadByExecution(stale.readId()).orElseThrow().state()).isEqualTo(ReadState.PREPARING);
        assertThat(lifecycle.recordDrained(stale, now)).isTrue();

        var active = read(key, "training-read-2", "current-incarnation", 12, now);
        lifecycle.prepareRead(active, intent, now);
        assertThat(lifecycle.activateRead(active, now)).isTrue();
        assertThat(lifecycle.requestClose(id.tenantId(), active.readId(), "owner", now).orElseThrow().state())
                .isEqualTo(ReadState.CLOSING);
        assertThat(lifecycle.activateRead(active, now)).isFalse();
        lifecycle.retire(key, now);
        assertThatThrownBy(() -> lifecycle.prepareRead(active, intent, now))
                .hasMessageContaining("live published range");
        assertThat(lifecycle.claimSourceRelease(key, now.plusSeconds(121))).isEmpty();
        assertThat(lifecycle.recordDrained(active, now)).isTrue();
        assertThat(lifecycle.findRead(id.tenantId(), active.readId()).orElseThrow().state()).isEqualTo(ReadState.DRAINED);
    }

    private static ReadRequest read(Key key, String id, String ownerIncarnation, long fence, Instant now) {
        return new ReadRequest(key, SHA, "owner", id, 0, 10, List.of("label"), "worker", "worker-incarnation",
                "coordinator", ownerIncarnation, fence, now.plusSeconds(60));
    }
}
