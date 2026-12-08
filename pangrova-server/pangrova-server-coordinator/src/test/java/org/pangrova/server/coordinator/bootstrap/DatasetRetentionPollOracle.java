package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.enums.TrainingDatasetState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.coordinator.feature.TrainingDatasetRetentionMaintenance;
import org.pangrova.coordinator.testinfra.ModelAuthorityFixtures;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.persistence.ai.postgresql.controlplane.AiInfrastructureStores;
import org.pangrova.persistence.generation.api.job.GenerationJobStore;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/** Runs the Coordinator's production maintenance loop against original, published PostgreSQL receipts. */
final class DatasetRetentionPollOracle {
    private DatasetRetentionPollOracle() { }

    static void verify(DataSource db, TrainingDatasetLifecycleStore store, GenerationJobStore jobs,
            Key key, GenerationManifest manifest, Instant created) throws SQLException {
        try (var connection = db.getConnection(); var sql = connection.createStatement()) {
            sql.execute("ANALYZE artifact_build_outputs");
            sql.execute("ANALYZE training_dataset_reclaim_members");
            sql.execute("ALTER FUNCTION dataset_reclaim_receipt(artifact_build_outputs) "
                    + "RENAME TO original_receipt_digest");
            sql.execute("CREATE TABLE observed_digests(statement_text text)");
            sql.execute("""
                    CREATE FUNCTION dataset_reclaim_receipt(o artifact_build_outputs) RETURNS bytea
                    LANGUAGE plpgsql VOLATILE STRICT AS $$
                    BEGIN
                        INSERT INTO observed_digests VALUES(current_query());
                        RETURN original_receipt_digest(o);
                    END $$
                    """);
        }
        var acknowledged = new HashSet<String>();
        var unavailable = new AtomicBoolean();
        Consumer<TrainingDatasetLifecycleStore.ArtifactReclaim> storage = receipt -> {
            if (unavailable.get()) throw new IllegalStateException("Exact storage temporarily unavailable");
            assertThat(acknowledged.add(receipt.objectId())).isTrue();
        };
        assertThat(poll(store, jobs, manifest, created, storage)).isFalse();
        assertThat(digests(db)).isZero();
        var expired = created.plusSeconds(61);
        assertThat(poll(store, jobs, manifest, expired, storage)).isTrue();
        assertThat(acknowledged).hasSize(4);
        assertThat(digests(db)).isEqualTo(8);
        var stores = ModelAuthorityFixtures.artifacts();
        var restarted = AiInfrastructureStores.trainingDatasets(db, stores.builds(db), stores.authority(),
                new JdbcExecutionTransactionFence());
        assertThat(poll(restarted, jobs, manifest, expired, storage)).isFalse();
        assertThat(digests(db)).isEqualTo(8);
        unavailable.set(true);
        assertThat(poll(restarted, jobs, manifest, expired.plusSeconds(1), storage)).isFalse();
        assertThat(digests(db)).isEqualTo(12);
        unavailable.set(false);
        assertThat(poll(restarted, jobs, manifest, expired.plusSeconds(900), storage)).isFalse();
        assertThat(digests(db)).isEqualTo(12);
        var due = expired.plusSeconds(901);
        for (int before = 4; before < 257; before += 4) {
            int count = Math.min(4, 257 - before);
            assertThat(poll(restarted, jobs, manifest, due, storage)).isEqualTo(before + count < 257);
            assertThat(acknowledged).hasSize(before + count);
            assertThat(digests(db)).isEqualTo(2 * (before + count) + 4);
            if (before == 244) requireIndexedPagePlan(db, manifest);
            due = due.plusSeconds(1);
        }
        assertThat(restarted.find(key).orElseThrow().state()).isEqualTo(TrainingDatasetState.RETIRED);
        assertThat(poll(restarted, jobs, manifest, due, storage)).isFalse();
        assertThat(digests(db)).isEqualTo(518);
    }

    private static boolean poll(TrainingDatasetLifecycleStore store, GenerationJobStore jobs,
            GenerationManifest manifest, Instant now, Consumer<TrainingDatasetLifecycleStore.ArtifactReclaim> storage) {
        return new TrainingDatasetRetentionMaintenance(store, jobs,
                (v, claims) -> claims.forEach(claim -> store.acknowledgeSourceRelease(claim, now)),
                version -> jobs.findPublishedGeneration(manifest.tenantId(), manifest.artifactId(),
                        manifest.generation(), manifest.sourceSnapshot()).orElseThrow(),
                (version, receipts, ack) -> receipts.forEach(receipt -> {
                    storage.accept(receipt);
                    ack.accept(new TrainingDatasetLifecycleStore.ArtifactReclaimCompletion(receipt,
                            java.util.Optional.empty()));
                }), Clock.fixed(now, ZoneOffset.UTC)).poll();
    }

    private static int digests(DataSource db) throws SQLException {
        try (var connection = db.getConnection(); var query = connection.createStatement();
                var rows = query.executeQuery("SELECT count(*) FROM observed_digests")) {
            assertThat(rows.next()).isTrue();
            return rows.getInt(1);
        }
    }

    private static void requireIndexedPagePlan(DataSource db, GenerationManifest manifest) throws SQLException {
        try (var connection = db.getConnection(); var query = connection.createStatement()) {
            query.execute("ANALYZE artifact_build_outputs");
            String candidateSql;
            try (var rows = query.executeQuery(
                    "SELECT statement_text FROM observed_digests WHERE statement_text LIKE 'SELECT o.*%' LIMIT 1")) {
                assertThat(rows.next()).isTrue();
                candidateSql = rows.getString(1);
            }
            try (var explain = connection.prepareStatement("EXPLAIN (ANALYZE, COSTS OFF) "
                    + candidateSql.replaceAll("\\$[123]", "?"))) {
                explain.setString(1, manifest.tenantId());
                explain.setString(2, manifest.jobId());
                explain.setInt(3, 4);
                // EXPLAIN ANALYZE executes the real captured query. Roll its four observations back.
                connection.setAutoCommit(false);
                try (var rows = explain.executeQuery()) {
                    var plan = new StringBuilder();
                    while (rows.next()) plan.append(rows.getString(1)).append('\n');
                    assertThat(plan.toString()).contains("dataset_unacknowledged_reclaim_page",
                            "training_dataset_reclaim_members_pkey", "rows=1 loops=4");
                } finally {
                    connection.rollback();
                }
            }
        }
    }
}
