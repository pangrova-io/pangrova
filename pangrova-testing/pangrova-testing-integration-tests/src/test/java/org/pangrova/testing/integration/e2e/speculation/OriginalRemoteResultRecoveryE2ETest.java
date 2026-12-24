package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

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
        run(false);
    }

    @Test
    void sameAuthenticatedRetryKeepsAlreadyIssuedAdaptiveJoinTasks() throws Exception {
        run(true);
    }

    @Test
    void sameAuthenticatedRetryStartsOnlyTheUntouchedAdaptiveComputeAndResult() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                verifyUnissuedCompute(processes, false, false);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Original adaptive recovery diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void sameAuthenticatedRetryRecoversOnlyUntouchedTemporalV2BucketsUnderSuccessorFence() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                verifyUnissuedCompute(processes, true, false);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Original temporal recovery diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void sameAuthenticatedRetryRecoversOnlyUntouchedTemporalV2HaloUnderSuccessorFence() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                verifyUnissuedCompute(processes, true, true);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Original temporal halo recovery diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void run(boolean adaptiveJoin) throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                verify(processes, adaptiveJoin);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Original result recovery diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private record QueryCase(String sql, List<List<Long>> rows, boolean adaptiveJoin) {
        QueryCase {
            rows = rows.stream().map(List::copyOf).toList();
        }

        List<List<String>> textRows() {
            return rows.stream().map(row -> row.stream().map(String::valueOf).toList()).toList();
        }
    }

    private static QueryCase seedQuery(IndependentLocalProcesses processes, boolean adaptiveJoin) throws Exception {
        if (!adaptiveJoin) {
            processes.command("CREATE TABLE " + TABLE + " (payload BIGINT)", ResultProtocol.GRPC_TLS);
            for (long value = 1; value <= 12; value++) {
                processes.command("INSERT INTO " + TABLE + " VALUES (" + value + ")", ResultProtocol.GRPC_TLS);
            }
            return new QueryCase("SELECT COUNT(*), SUM(payload) FROM " + TABLE, List.of(List.of(12L, 78L)), false);
        }
        String left = TABLE + "_left";
        String right = TABLE + "_right";
        RemoteShuffleSqlCoalescingE2ETest.seedJoinInput(processes, left, 100, 2);
        RemoteShuffleSqlCoalescingE2ETest.seedJoinInput(processes, right, 200, 3);
        String sql = "SELECT COUNT(*), SUM(COALESCE(l.payload, 0) + COALESCE(r.payload, 0)) FROM "
                + left + " l FULL OUTER JOIN " + right + " r ON l.id = r.id";
        return new QueryCase(sql, List.of(List.of(8L, 1826L)), true);
    }

    private static void verify(IndependentLocalProcesses processes, boolean adaptiveJoin) throws Exception {
        processes.startCoordinatorAndFirstWorker();
        processes.createSourceCatalog();
        var selected = seedQuery(processes, adaptiveJoin);
        processes.startSecondWorker();
        var baseline = processes.query(selected.sql(), ResultProtocol.GRPC_TLS);
        assertThat(RemoteShuffleSqlCoalescingE2ETest.resultRows(baseline.output()))
                .containsExactlyInAnyOrderElementsOf(selected.textRows());
        await("ordinary comparison query drained before isolated restart").atMost(WAIT).untilAsserted(() -> {
            assertThat(processes.status(baseline.queryId()).drained()).isTrue();
            assertThat(processes.activeTenantReservations()).isZero();
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
        });
        var observed = processes.originalResultFixtureReport(Map.of(
                "fixtureOnly", true, "baselineQuery", baseline.queryId(), "transport", "GRPC_TLS",
                "adaptiveJoin", adaptiveJoin));
        processes.qualifyOriginalResultForIsolatedRestart(observed);
        processes.restartStageCoordinatorKeepingWorkers(() -> { });

        String key = UUID.randomUUID().toString();
        String keyDigest = Sha256Digests.sha256Hex(key);
        DataSource database = processes.metadataDataSource();
        try (var barrier = OriginalStageIssuanceBarrier.installForOriginalResult(database, keyDigest);
                var client = processes.coordinatorClientBuilder().build()) {
            String id = client.submitQuery(selected.sql(), Map.of(), key).queryId();
            await("original terminal issuance waits in PostgreSQL").atMost(WAIT)
                    .until(() -> barrier.blockedBackend().isPresent());
            int output = originalOutput(database, id, keyDigest);
            var previous = OriginalStageIssuanceBarrier.committedTasks(database, id);
            assertThat(previous).isNotEmpty().noneMatch(task -> task.stageId() == output)
                    .extracting(OriginalStageIssuanceBarrier.Issuance::workerId)
                    .contains("local-worker-1", "local-worker-2");
            var adaptive = selected.adaptiveJoin()
                    ? Optional.of(observeAdaptiveJoin(processes, database, id, output, previous))
                    : Optional.<AdaptivePublication>empty();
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
            assertRecoveredStream(processes, database, selected, key, id, output, previous, previousFence);
            if (adaptive.isPresent()) {
                var original = adaptive.orElseThrow();
                assertThat(readAdaptivePublication(database, id, original.stage(), 1)).isEqualTo(original);
            }
        }
    }

    private static QueryCase seedTemporalQuery(IndependentLocalProcesses processes, boolean halo) throws Exception {
        String frames = TABLE + "_temporal_frames";
        String observations = TABLE + "_temporal_observations";
        var protocol = ResultProtocol.GRPC_TLS;
        processes.command("CREATE TABLE " + frames + " (episode BIGINT, event_ns BIGINT, id BIGINT)", protocol);
        processes.command("CREATE TABLE " + observations
                + " (episode BIGINT, event_ns BIGINT, seq BIGINT, obs_id BIGINT)", protocol);
        for (int group = 1; group <= 4; group++) {
            long id = group * 100L;
            processes.command("INSERT INTO " + frames + " VALUES (" + group + ",10," + id
                    + "),(" + group + ",20," + (id + 1) + "),(" + group + ",100," + (id + 2) + ")", protocol);
            processes.command("INSERT INTO " + observations + " VALUES (" + group + ",8,0," + id
                    + "),(" + group + ",12,0," + (id + 1) + "),(" + group + ",22,0," + (id + 2) + ")", protocol);
        }
        String relation = " FROM " + frames + " r LEFT ASOF JOIN " + observations
                + " o MATCH_CONDITION (r.event_ns >= o.event_ns) ON r.episode = o.episode"
                + " TOLERANCE_NS 5 TIE_BREAK BY (o.seq, o.obs_id) MODE NEAREST"
                + " RESOURCE_BUDGET (100000, 83886080)";
        if (halo) {
            // References on home boundaries see the exact preceding and following halo;
            // an equal-distance earlier match and a missing match are both observable.
            var rows = new ArrayList<List<Long>>();
            for (long group = 1; group <= 4; group++) {
                long id = group * 100;
                rows.add(List.of(id, id));
                rows.add(List.of(id + 1, id + 2));
                rows.add(List.of(id + 2, -1L));
            }
            return new QueryCase("SELECT r.id, COALESCE(o.obs_id,-1) AS matched" + relation
                    + " TIME_BUCKET_NS 10", rows, true);
        }
        return new QueryCase("SELECT COUNT(*), SUM(COALESCE(o.obs_id,0))" + relation,
                List.of(List.of(12L, 2008L)), true);
    }

    private static void verifyUnissuedCompute(IndependentLocalProcesses processes, boolean temporal, boolean halo)
            throws Exception {
        processes.startCoordinatorAndFirstWorker();
        processes.createSourceCatalog();
        var selected = temporal ? seedTemporalQuery(processes, halo) : seedQuery(processes, true);
        processes.startSecondWorker();
        var baseline = processes.query(selected.sql(), ResultProtocol.GRPC_TLS);
        assertThat(RemoteShuffleSqlCoalescingE2ETest.resultRows(baseline.output()))
                .containsExactlyInAnyOrderElementsOf(selected.textRows());
        await("baseline SQL releases its own Worker resources").atMost(WAIT).untilAsserted(() -> {
            assertThat(processes.status(baseline.queryId()).drained()).isTrue();
            assertThat(processes.activeTenantReservations()).isZero();
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
        });
        var report = processes.originalResultFixtureReport(Map.of(
                "fixtureOnly", true, "baselineQuery", baseline.queryId(), "transport", "GRPC_TLS",
                "unissuedAdaptiveCompute", true, "exactTemporalV2", temporal, "exactTemporalHalo", halo));
        processes.qualifyOriginalResultForIsolatedRestart(report, true);
        processes.restartStageCoordinatorKeepingWorkers(() -> { });
        String key = "fixture-" + UUID.randomUUID();
        String digest = Sha256Digests.sha256Hex(key);
        var database = processes.metadataDataSource();
        try (var barrier = OriginalStageIssuanceBarrier.installForOriginalCompute(database, digest);
                var client = processes.coordinatorClientBuilder().build()) {
            String id = client.submitQuery(selected.sql(), Map.of(), key).queryId();
            await("old compute has not allocated its output").atMost(WAIT)
                    .until(() -> barrier.blockedBackend().isPresent());
            int output = originalOutput(database, id, digest);
            int compute = originalCompute(database, id, digest);
            var previous = OriginalStageIssuanceBarrier.committedTasks(database, id);
            assertThat(previous).isNotEmpty().noneMatch(task -> task.stageId() == output || task.stageId() == compute)
                    .extracting(OriginalStageIssuanceBarrier.Issuance::workerId)
                    .contains("local-worker-1", "local-worker-2");
            long fence = previous.get(0).ownerFence();
            assertThat(previous).allMatch(task -> task.ownerFence() == fence);
            var retainedInputs = halo ? originalHaloInputPublications(database, id, previous)
                    : List.<AdaptivePublication>of();
            processes.restartStageCoordinatorKeepingWorkers(() -> {
                barrier.cancelBlockedIssuance();
                await("old allocation transaction rolls back").atMost(WAIT)
                        .until(() -> barrier.blockedBackend().isEmpty());
                assertThat(OriginalStageIssuanceBarrier.committedTasks(database, id)).isEqualTo(previous);
                barrier.close();
            });
            int computeTasks = temporal ? 4 : 1;
            assertRecoveredStream(processes, database, selected, key, id, output, previous, fence, compute, computeTasks);
            assertThat(readAdaptivePublication(database, id, compute, computeTasks).commit()).isNotBlank();
            if (halo) {
                assertThat(originalHaloInputPublications(database, id, previous)).isEqualTo(retainedInputs);
            }
        }
    }

    private static void assertRecoveredStream(IndependentLocalProcesses processes, DataSource database,
            QueryCase selected, String key, String id, int output, List<OriginalStageIssuanceBarrier.Issuance> previous,
            long previousFence) throws Exception {
        assertRecoveredStream(processes, database, selected, key, id, output, previous, previousFence, -1, 0);
    }

    private static void assertRecoveredStream(IndependentLocalProcesses processes, DataSource database,
            QueryCase selected, String key, String id, int output, List<OriginalStageIssuanceBarrier.Issuance> previous,
            long previousFence, int compute, int computeTasks) throws Exception {
        var status = new AtomicReference<QueryStatusResponse>();
        var temporalAdmissions = new AtomicReference<List<OriginalStageIssuanceBarrier.Issuance>>();
        try (var fresh = processes.coordinatorClientBuilder().build()) {
            await("same authenticated receipt gets the actual Native result").atMost(WAIT)
                    .ignoreExceptionsMatching(failure -> failure
                            instanceof org.pangrova.common.client.exception.PangrovaClientException pending
                            && List.of("NOT_FOUND", "QUERY_RECOVERY_PENDING").contains(pending.errorCode()))
                    .untilAsserted(() -> {
                        assertThat(fresh.submitQuery(selected.sql(), Map.of(), key).queryId()).isEqualTo(id);
                        var current = fresh.getQueryStatus(id);
                        assertThat(current.state()).isNotIn("FAILED", "CANCELLED");
                        assertThat(current.resultEndpoint()).isNotNull();
                        status.set(current);
                    });
            assertThat(status.get().resultEndpoint().protocol()).isEqualTo(ResultProtocol.GRPC_TLS.value());
            assertRecoveredAdmissions(database, id, output, previous, previousFence, compute, computeTasks);
            if (computeTasks > 1) {
                temporalAdmissions.set(OriginalStageIssuanceBarrier.committedTasks(database, id));
            }
            var rows = new ArrayList<List<Long>>();
            try (var cursor = fresh.openResult(status.get().resultEndpoint(),
                    System.currentTimeMillis() + WAIT.toMillis())) {
                while (cursor.next()) {
                    assertThat(rows).hasSizeLessThan(selected.rows().size());
                    rows.add(List.of(((Number) cursor.value(0)).longValue(), ((Number) cursor.value(1)).longValue()));
                }
            }
            assertThat(rows).containsExactlyInAnyOrderElementsOf(selected.rows());
        }
        await("complete result, task and remote object drain").atMost(WAIT).untilAsserted(() -> {
            var terminal = processes.status(id);
            assertThat(terminal.state()).isEqualTo("FINISHED");
            assertThat(terminal.drained()).isTrue();
            if (computeTasks > 1) {
                // The original fixture has 12 reference rows, even when its final result is one aggregate row.
                TemporalMatchWorkerProof.require(processes, id, compute, 12, temporalAdmissions.get());
            }
            assertRecoveredAdmissions(database, id, output, previous, previousFence, compute, computeTasks);
            assertThat(processes.activeTenantReservations()).isZero();
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
        });
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private record AdaptivePublication(int stage, String registration, String commit) {}

    private static List<AdaptivePublication> originalHaloInputPublications(DataSource database, String id,
            List<OriginalStageIssuanceBarrier.Issuance> previous) throws Exception {
        var stages = previous.stream().map(OriginalStageIssuanceBarrier.Issuance::stageId).distinct().sorted().toList();
        // The untouched temporal compute consumes exactly its two complete
        // original HASH producer registrations; successor must not replace either.
        assertThat(stages).hasSize(2);
        var inputs = new ArrayList<AdaptivePublication>(2);
        for (int stage : stages) {
            long producers = previous.stream().filter(task -> task.stageId() == stage)
                    .map(OriginalStageIssuanceBarrier.Issuance::partitionId).distinct().count();
            inputs.add(readAdaptivePublication(database, id, stage, Math.toIntExact(producers)));
        }
        return List.copyOf(inputs);
    }

    private static AdaptivePublication observeAdaptiveJoin(IndependentLocalProcesses processes, DataSource database,
            String id, int output, List<OriginalStageIssuanceBarrier.Issuance> previous) throws Exception {
        var decision = Pattern.compile("event=shuffle_input_coalesced queryId=" + Pattern.quote(id)
                + " stageId=(\\d+) sourcePartitions=4 consumers=1 inputs=2");
        var match = decision.matcher(processes.coordinatorLog());
        assertThat(match.find()).as("Original two-input Native coalescing decision").isTrue();
        int stage = Integer.parseInt(match.group(1));
        assertThat(stage).isNotEqualTo(output);
        assertThat(previous.stream().filter(task -> task.stageId() == stage)).singleElement()
                .satisfies(task -> assertThat(task.partitionId()).isZero());
        return readAdaptivePublication(database, id, stage, 1);
    }

    private static AdaptivePublication readAdaptivePublication(DataSource database, String id, int stage, int producers)
            throws Exception {
        try (var connection = database.getConnection(); var statement = connection.prepareStatement("""
                SELECT witness ->> 'registration', witness ->> 'publication'
                FROM query_state_journal q,
                     LATERAL jsonb_each(q.live_read_shuffle_evidence) as envelope(coordinate, witness)
                WHERE q.query_id = ? AND q.state = 'QUEUED' AND split_part(coordinate, ':', 1) = ?
                """)) {
            statement.setString(1, id);
            statement.setString(2, Integer.toString(stage));
            try (var row = statement.executeQuery()) {
                assertThat(row.next()).isTrue();
                var retained = new AdaptivePublication(stage, row.getString(1), row.getString(2));
                assertThat(retained.registration()).isNotBlank();
                assertThat(retained.commit()).isNotBlank();
                var mapper = JsonMapperFactory.shared();
                var registration = mapper.readTree(HexFormat.of().parseHex(retained.registration()));
                assertThat(registration.path("producerCount").asInt()).isEqualTo(producers);
                assertThat(registration.path("publication").path("stageId").asInt()).isEqualTo(stage);
                var commit = mapper.readTree(HexFormat.of().parseHex(retained.commit()));
                assertThat(commit.path("contentSha256").asText()).matches("[0-9a-f]{64}");
                assertThat(row.next()).isFalse();
                return retained;
            }
        }
    }

    private static void assertRecoveredAdmissions(DataSource database, String id, int output,
            List<OriginalStageIssuanceBarrier.Issuance> previous, long previousFence, int compute, int computeTasks) throws Exception {
        var admitted = OriginalStageIssuanceBarrier.committedTasks(database, id);
        assertThat(admitted.stream().filter(task -> task.stageId() != output && task.stageId() != compute))
                .containsExactlyElementsOf(previous);
        if (compute >= 0) {
            var admittedCompute = admitted.stream().filter(task -> task.stageId() == compute).toList();
            assertThat(admittedCompute).hasSize(computeTasks).allSatisfy(task -> {
                assertThat(task.ownerFence()).isGreaterThan(previousFence);
                assertThat(previous).anyMatch(producer -> producer.workerId().equals(task.workerId())
                        && producer.workerIncarnation().equals(task.workerIncarnation()));
            });
            assertThat(admittedCompute.stream().map(OriginalStageIssuanceBarrier.Issuance::partitionId).sorted().toList())
                    .containsExactlyElementsOf(java.util.stream.IntStream.range(0, computeTasks).boxed().toList());
            if (computeTasks > 1) {
                assertThat(admittedCompute).extracting(OriginalStageIssuanceBarrier.Issuance::workerId)
                        .contains("local-worker-1", "local-worker-2");
            }
        }
        assertThat(admitted.stream().filter(task -> task.stageId() == output)).singleElement().satisfies(task -> {
            assertThat(task.ownerFence()).isGreaterThan(previousFence);
            assertThat(previous).anyMatch(producer -> producer.workerId().equals(task.workerId())
                    && producer.workerIncarnation().equals(task.workerIncarnation()));
        });
    }

    private static int originalCompute(DataSource database, String id, String digest) throws Exception {
        try (var connection = database.getConnection(); var statement = connection.prepareStatement("""
                SELECT (convert_from(live_read_checkpoint, 'UTF8')::jsonb->'resultProducers'->>0)::integer
                  FROM query_state_journal WHERE query_id = ? AND idempotency_key_digest = ? AND state='QUEUED'
                """)) {
            statement.setString(1, id);
            statement.setString(2, digest);
            try (var row = statement.executeQuery()) {
                assertThat(row.next()).isTrue();
                int producer = row.getInt(1);
                assertThat(row.wasNull()).isFalse();
                assertThat(row.next()).isFalse();
                return producer;
            }
        }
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
