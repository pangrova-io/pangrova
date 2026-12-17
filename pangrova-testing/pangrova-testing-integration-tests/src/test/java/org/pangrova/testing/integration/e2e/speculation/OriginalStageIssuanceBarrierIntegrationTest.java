package org.pangrova.testing.integration.e2e.speculation;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.postgres.SharedPostgresContainer;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.query.api.journal.JournalEventContext;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Tag("integration")
class OriginalStageIssuanceBarrierIntegrationTest {
    private static final int DOWNSTREAM = 3;
    private static final long ORIGINAL_FENCE = 8;

    @Test
    void observesOnlyTheOriginalUncommittedStageAndRollsItBackOnBackendExit() throws Exception {
        var database = SharedPostgresContainer.isolatedDataSource("fixture_original_stage_issue");
        Flyway.configure().dataSource(database).locations("classpath:db/migration").load().migrate();
        String query = UUID.randomUUID().toString();
        var executor = Executors.newSingleThreadExecutor();
        try (var barrier = OriginalStageIssuanceBarrier.install(database, query, DOWNSTREAM, ORIGINAL_FENCE)) {
            var original = executor.submit(() -> {
                try {
                    insertFixtureIssuance(database, query, "old", DOWNSTREAM, ORIGINAL_FENCE);
                    throw new AssertionError("Original issuance unexpectedly committed");
                } catch (SQLException terminated) {
                    return terminated.getSQLState();
                }
            });
            await().atMost(Duration.ofSeconds(5)).until(() -> barrier.blockedBackend().isPresent());
            assertThat(barrier.originalIssuanceRows()).isZero();
            insertFixtureIssuance(database, query, "unrelated-stage", DOWNSTREAM - 1, ORIGINAL_FENCE);
            insertFixtureIssuance(database, UUID.randomUUID().toString(), "unrelated-query", DOWNSTREAM,
                    ORIGINAL_FENCE);
            assertThat(barrier.originalIssuanceRows()).isZero();
            var originalCohort = barrier.committedTasks();
            assertThat(originalCohort).extracting(OriginalStageIssuanceBarrier.Issuance::taskId)
                    .containsExactly("unrelated-stage");
            assertThat(original).isNotDone();

            stopOnlyBlockedFixtureBackend(database, barrier.blockedBackend().orElseThrow());
            assertThat(original.get(5, TimeUnit.SECONDS)).isEqualTo("57P01");
            assertThat(barrier.originalIssuanceRows()).isZero();
            assertThat(barrier.blockedBackend()).isEmpty();
            assertThat(barrier.committedTasks()).containsExactlyElementsOf(originalCohort);

            // A replacement can append its untouched input stage after the original transaction exits.
            insertFixtureIssuance(database, query, "replacement-fence", DOWNSTREAM, ORIGINAL_FENCE + 1);
            var committed = barrier.committedTasks();
            assertThat(committed.subList(0, originalCohort.size())).containsExactlyElementsOf(originalCohort);
            assertThat(committed).extracting(OriginalStageIssuanceBarrier.Issuance::taskId)
                    .containsExactly("unrelated-stage", "replacement-fence");
            assertThat(committed).extracting(OriginalStageIssuanceBarrier.Issuance::ownerFence)
                    .containsExactly(ORIGINAL_FENCE, ORIGINAL_FENCE + 1);
            assertThat(committed).extracting(OriginalStageIssuanceBarrier.Issuance::workerId)
                    .containsExactly("producer-worker", "replacement-worker");
            assertThat(committed).extracting(OriginalStageIssuanceBarrier.Issuance::workerIncarnation)
                    .doesNotHaveDuplicates();
            assertThat(committed).extracting(OriginalStageIssuanceBarrier.Issuance::canonicalSealSha256)
                    .doesNotHaveDuplicates();
            assertThat(barrier.originalIssuanceRows()).isZero();
        } finally {
            executor.shutdownNow();
        }
        insertFixtureIssuance(database, query, "after-fixture", DOWNSTREAM, ORIGINAL_FENCE);
    }

    @Test
    void keyedHttpBarrierSelectsTheOriginalOutputFromTheAcceptedCheckpoint() throws Exception {
        var database = SharedPostgresContainer.isolatedDataSource("fixture_original_http_output");
        Flyway.configure().dataSource(database).locations("classpath:db/migration").load().migrate();
        var anchors = new org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore(database);
        var query = UUID.randomUUID().toString();
        var owner = anchors.tryAcquire(query, "coordinator", "old-incarnation", Duration.ofSeconds(30)).orElseThrow();
        var key = "9".repeat(64);
        var accepted = new org.pangrova.query.api.journal.QueryAcceptanceRequest("reader", key, "e".repeat(64));
        String url;
        try (var connection = database.getConnection()) {
            url = connection.getMetaData().getURL();
        }
        try (var journal = new org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal(database,
                new org.pangrova.persistence.query.api.state.StateJournalConfig("JDBC", url, 50, 20, 24, 50_000))) {
            var event = new org.pangrova.query.api.journal.QueryStateEvent(JournalEventContext.create(1, "coordinator"),
                    query, "SELECT 1", "{}", "QUEUED", null,
                    org.pangrova.query.api.journal.QueryAcceptance.pending(accepted, query, 1000));
            journal.acceptFencedQuerySync(event, owner);
            assertThat(journal.freezeLiveReadCheckpoint(owner, event.context().eventId(),
                    "{\"resultStage\":3}".getBytes(java.nio.charset.StandardCharsets.UTF_8))).isTrue();
        }
        var executor = Executors.newSingleThreadExecutor();
        try (var barrier = OriginalStageIssuanceBarrier.installForOriginalResult(database, key)) {
            insertFixtureIssuance(database, query, "already-issued-input", DOWNSTREAM - 1, owner.fencingToken());
            var old = executor.submit(() -> {
                try {
                    insertFixtureIssuance(database, query, "not-admitted-result", DOWNSTREAM, owner.fencingToken());
                    throw new AssertionError("Designated fixture output unexpectedly committed");
                } catch (SQLException stopped) {
                    return stopped.getSQLState();
                }
            });
            await().atMost(Duration.ofSeconds(5)).until(() -> barrier.blockedBackend().isPresent());
            assertThat(OriginalStageIssuanceBarrier.committedTasks(database, query))
                    .extracting(OriginalStageIssuanceBarrier.Issuance::taskId).containsExactly("already-issued-input");
            barrier.cancelBlockedIssuance();
            assertThat(old.get(5, TimeUnit.SECONDS)).isEqualTo("57014");
            assertThat(barrier.blockedBackend()).isEmpty();
            barrier.cancelBlockedIssuance();
        } finally {
            executor.shutdownNow();
        }
    }

    private static void stopOnlyBlockedFixtureBackend(DataSource database, int pid) throws SQLException {
        try (var connection = database.getConnection();
                var statement = connection.prepareStatement("SELECT pg_terminate_backend(?)")) {
            statement.setInt(1, pid);
            try (var row = statement.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getBoolean(1)).isTrue();
            }
        }
    }

    private static void insertFixtureIssuance(DataSource database, String query, String task, int stage, long fence)
            throws SQLException {
        try (var connection = database.getConnection(); var statement = connection.prepareStatement("""
                INSERT INTO task_state_journal(event_id,query_id,task_id,worker_id,state,stage_id,timestamp_ms,
                    coordinator_id,worker_host,worker_http_port,owner_incarnation,owner_fencing_token,admission_seal)
                VALUES (?,?,?,?,'SCHEDULED',?,1,'coordinator','127.0.0.1',9000,'old-incarnation',?,?)
                """)) {
            statement.setObject(1, UUID.randomUUID());
            statement.setString(2, query);
            statement.setString(3, task);
            var worker = fence == ORIGINAL_FENCE ? "producer-worker" : "replacement-worker";
            statement.setString(4, worker);
            statement.setInt(5, stage);
            statement.setLong(6, fence);
            statement.setBytes(7, TaskAdmissionSealRequest.newBuilder().setAttempt(TaskAttemptId.newBuilder()
                    .setTaskId(task).setQueryOrJobId(query).setStageId(stage)
                    .setWorkerExecutionIdentity(org.pangrova.protocol.v2.WorkerExecutionIdentity.newBuilder()
                            .setAdmissionDomainId("a05a1a01-a489-4f66-91f6-f8449be4aa3d")
                            .setIncarnationId(fence == ORIGINAL_FENCE ? "a2c3087f-b79b-47a2-85ad-855ab12fd952"
                                    : "72043306-b779-4e29-a10c-c19ec7c3b5f4"))
                    .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId("coordinator")
                            .setOwnerIncarnation("old-incarnation").setFencingToken(fence))).build().toByteArray());
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
    }
}
