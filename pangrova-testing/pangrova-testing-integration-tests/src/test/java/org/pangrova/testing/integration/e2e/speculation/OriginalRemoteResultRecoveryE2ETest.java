package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.crypto.Sha256Digests;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Packaged public SQL plus real Remote Shuffle; signs only an isolated fixture, never release evidence. */
@org.pangrova.testing.testkit.E2ETest
@org.junit.jupiter.api.parallel.ResourceLock("pangrova-shuffle-acceptance-aws-properties")
class OriginalRemoteResultRecoveryE2ETest extends org.pangrova.testing.testkit.ContainerTestBase {
    private static final Duration WAIT = Duration.ofMinutes(2);
    private static final String TABLE = "spec_catalog.default.original_result_recovery";

    @Test
    void sameAuthenticatedRetryRunsOnlyTheUntouchedNativeResultAfterCoordinatorExit() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                verify(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Original result recovery diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verify(IndependentLocalProcesses processes) throws Exception {
        processes.startCoordinatorAndFirstWorker();
        processes.createSourceCatalog();
        processes.command("CREATE TABLE " + TABLE + " (payload BIGINT)", ResultProtocol.GRPC_TLS);
        for (long value = 1; value <= 12; value++) {
            processes.command("INSERT INTO " + TABLE + " VALUES (" + value + ")", ResultProtocol.GRPC_TLS);
        }
        processes.startSecondWorker();

        String sql = "SELECT COUNT(*), SUM(payload) FROM " + TABLE;
        var baseline = processes.query(sql, ResultProtocol.GRPC_TLS);
        assertThat(baseline.output()).containsPattern("\\b12\\b[^\\r\\n]*\\b78\\b");
        await("ordinary comparison query drained before isolated restart").atMost(WAIT).untilAsserted(() -> {
            assertThat(processes.status(baseline.queryId()).drained()).isTrue();
            assertThat(processes.activeTenantReservations()).isZero();
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
        });
        var observed = processes.originalResultFixtureReport(Map.of(
                "fixtureOnly", true, "baselineQuery", baseline.queryId(), "transport", "GRPC_TLS"));
        processes.qualifyOriginalResultForIsolatedRestart(observed);
        processes.restartStageCoordinatorKeepingWorkers(() -> { });

        String key = UUID.randomUUID().toString();
        String keyDigest = Sha256Digests.sha256Hex(key);
        DataSource database = processes.metadataDataSource();
        try (var barrier = OriginalStageIssuanceBarrier.installForOriginalResult(database, keyDigest);
                var client = processes.coordinatorClientBuilder().build()) {
            String id = client.submitQuery(sql, Map.of(), key).queryId();
            await("original terminal issuance waits in PostgreSQL").atMost(WAIT)
                    .until(() -> barrier.blockedBackend().isPresent());
            int output = originalOutput(database, id, keyDigest);
            var previous = OriginalStageIssuanceBarrier.committedTasks(database, id);
            assertThat(previous).isNotEmpty().noneMatch(task -> task.stageId() == output)
                    .extracting(OriginalStageIssuanceBarrier.Issuance::workerId)
                    .contains("local-worker-1", "local-worker-2");
            long previousFence = previous.get(0).ownerFence();
            assertThat(previous).allMatch(task -> task.ownerFence() == previousFence);
            processes.restartStageCoordinatorKeepingWorkers(() -> {
                // The database backend can outlive its dead JDBC client while waiting for the test's lock.
                // Cancel only the fixture transaction observed on this isolated advisory lock before releasing it.
                barrier.cancelBlockedIssuance();
                await("old transaction rolled back before removing the barrier").atMost(WAIT)
                        .until(() -> barrier.blockedBackend().isEmpty());
                assertThat(OriginalStageIssuanceBarrier.committedTasks(database, id)).isEqualTo(previous);
                barrier.close();
            });
            assertRecoveredStream(processes, database, sql, key, id, output, previous, previousFence);
        }
    }

    private static void assertRecoveredStream(IndependentLocalProcesses processes, DataSource database,
            String sql, String key, String id, int output, List<OriginalStageIssuanceBarrier.Issuance> previous,
            long previousFence) throws Exception {
        var status = new AtomicReference<QueryStatusResponse>();
        try (var fresh = processes.coordinatorClientBuilder().build()) {
            await("same authenticated receipt gets the actual Native result").atMost(WAIT)
                    .ignoreExceptionsMatching(failure -> failure
                            instanceof org.pangrova.common.client.exception.PangrovaClientException pending
                            && List.of("NOT_FOUND", "QUERY_RECOVERY_PENDING").contains(pending.errorCode()))
                    .untilAsserted(() -> {
                        assertThat(fresh.submitQuery(sql, Map.of(), key).queryId()).isEqualTo(id);
                        var current = fresh.getQueryStatus(id);
                        assertThat(current.state()).isNotIn("FAILED", "CANCELLED");
                        assertThat(current.resultEndpoint()).isNotNull();
                        status.set(current);
                    });
            assertThat(status.get().resultEndpoint().protocol()).isEqualTo(ResultProtocol.GRPC_TLS.value());
            assertRecoveredAdmissions(database, id, output, previous, previousFence);
            var values = new ArrayList<Number>();
            try (var cursor = fresh.openResult(status.get().resultEndpoint(),
                    System.currentTimeMillis() + WAIT.toMillis())) {
                assertThat(cursor.next()).isTrue();
                for (int i = 0; i < 2; i++) values.add((Number) cursor.value(i));
                assertThat(cursor.next()).isFalse();
            }
            assertThat(values.stream().map(Number::longValue)).containsExactly(12L, 78L);
        }
        await("complete result, task and remote object drain").atMost(WAIT).untilAsserted(() -> {
            var terminal = processes.status(id);
            assertThat(terminal.state()).isEqualTo("FINISHED");
            assertThat(terminal.drained()).isTrue();
            assertRecoveredAdmissions(database, id, output, previous, previousFence);
            assertThat(processes.activeTenantReservations()).isZero();
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
        });
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private static void assertRecoveredAdmissions(DataSource database, String id, int output,
            List<OriginalStageIssuanceBarrier.Issuance> previous, long previousFence) throws Exception {
        var admitted = OriginalStageIssuanceBarrier.committedTasks(database, id);
        assertThat(admitted.stream().filter(task -> task.stageId() != output)).containsExactlyElementsOf(previous);
        assertThat(admitted.stream().filter(task -> task.stageId() == output)).singleElement().satisfies(task -> {
            assertThat(task.ownerFence()).isGreaterThan(previousFence);
            assertThat(previous).anyMatch(producer -> producer.workerId().equals(task.workerId())
                    && producer.workerIncarnation().equals(task.workerIncarnation()));
        });
    }

    private static int originalOutput(DataSource database, String id, String digest) throws Exception {
        try (var connection = database.getConnection(); var statement = connection.prepareStatement("""
                SELECT (convert_from(live_read_checkpoint, 'UTF8')::jsonb->>'resultStage')::integer
                FROM query_state_journal WHERE query_id = ? AND idempotency_key_digest = ? AND state='QUEUED'
                """)) {
            statement.setString(1, id);
            statement.setString(2, digest);
            try (var row = statement.executeQuery()) {
                assertThat(row.next()).isTrue();
                int result = row.getInt(1);
                assertThat(row.wasNull()).isFalse();
                assertThat(row.next()).isFalse();
                return result;
            }
        }
    }
}
