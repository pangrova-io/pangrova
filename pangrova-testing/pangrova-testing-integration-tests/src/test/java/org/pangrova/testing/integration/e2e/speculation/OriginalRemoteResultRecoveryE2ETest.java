package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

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
    private static final String NAME = "original_result_recovery";
    private static final String TABLE = "spec_catalog.default." + NAME;
    private static final Map<String, List<String>> SINGLE = Map.of(NAME, List.of("payload"));
    private static final Map<String, List<String>> JOIN = Map.of(NAME + "_left", List.of("id", "payload"),
            NAME + "_right", List.of("id", "payload"));
    private static final Map<String, List<String>> TEMPORAL = Map.of(
            NAME + "_temporal_frames", List.of("episode", "event_ns", "id"),
            NAME + "_temporal_observations", List.of("episode", "event_ns", "seq", "obs_id"));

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
        try (var storage = new IndependentStageStorage(); var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                processes.startManagedShuffleSource(storage, JOIN);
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
        try (var storage = new IndependentStageStorage(); var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                processes.startManagedShuffleSource(storage, TEMPORAL);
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
        try (var storage = new IndependentStageStorage(); var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                processes.startManagedShuffleSource(storage, TEMPORAL);
                verifyUnissuedCompute(processes, true, true);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Original temporal halo recovery diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void run(boolean adaptiveJoin) throws Exception {
        try (var storage = new IndependentStageStorage(); var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                processes.startManagedShuffleSource(storage, adaptiveJoin ? JOIN : SINGLE);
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
        var selected = seedQuery(processes, adaptiveJoin);
        processes.requireManagedShuffleSources();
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
        try (var barrier = new OriginalStageIssuanceBarrier(processes.originalProposalDirectory(), keyDigest, false);
                var client = processes.coordinatorClientBuilder().build()) {
            String id = client.submitQuery(selected.sql(), Map.of(), key).queryId();
            await("original terminal proposal before Meta publication").atMost(WAIT)
                    .until(barrier::paused);
            var originalProof = processes.shuffle(id);
            int output = barrier.verify(processes, id, originalProof);
            var previous = OriginalStageIssuanceBarrier.committedTasks(originalProof, id);
            assertThat(previous).isNotEmpty().noneMatch(task -> task.stageId() == output)
                    .extracting(OriginalStageIssuanceBarrier.Issuance::workerId)
                    .contains("local-worker-1", "local-worker-2");
            var adaptive = selected.adaptiveJoin()
                    ? Optional.of(observeAdaptiveJoin(processes, originalProof, id, output, previous))
                    : Optional.<AdaptivePublication>empty();
            long previousFence = previous.get(0).ownerFence();
            assertThat(previous).allMatch(task -> task.ownerFence() == previousFence);
            processes.restartStageCoordinatorKeepingWorkers(barrier::close);
            var recovered = assertRecoveredStream(processes, selected, key, id, originalProof.event(), output, previous,
                    previousFence, -1, 0);
            if (adaptive.isPresent()) {
                var original = adaptive.orElseThrow();
                assertThat(readAdaptivePublication(recovered, original.stage(), 1)).isEqualTo(original);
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
        var selected = temporal ? seedTemporalQuery(processes, halo) : seedQuery(processes, true);
        processes.requireManagedShuffleSources();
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
        try (var barrier = new OriginalStageIssuanceBarrier(processes.originalProposalDirectory(), digest, true);
                var client = processes.coordinatorClientBuilder().build()) {
            String id = client.submitQuery(selected.sql(), Map.of(), key).queryId();
            await("old compute has not allocated its output").atMost(WAIT)
                    .until(barrier::paused);
            var originalProof = processes.shuffle(id);
            int compute = barrier.verify(processes, id, originalProof);
            int output = JsonMapperFactory.shared().readTree(originalProof.evidence().getCheckpoint().newInput())
                    .path("resultStage").asInt(-1);
            assertThat(output).isNotNegative();
            var previous = OriginalStageIssuanceBarrier.committedTasks(originalProof, id);
            assertThat(previous).isNotEmpty().noneMatch(task -> task.stageId() == output || task.stageId() == compute)
                    .extracting(OriginalStageIssuanceBarrier.Issuance::workerId)
                    .contains("local-worker-1", "local-worker-2");
            long fence = previous.get(0).ownerFence();
            assertThat(previous).allMatch(task -> task.ownerFence() == fence);
            var retainedInputs = halo ? originalHaloInputPublications(originalProof, previous)
                    : List.<AdaptivePublication>of();
            processes.restartStageCoordinatorKeepingWorkers(barrier::close);
            int computeTasks = temporal ? 4 : 1;
            var recovered = assertRecoveredStream(processes, selected, key, id, originalProof.event(), output, previous,
                    fence, compute, computeTasks);
            assertThat(readAdaptivePublication(recovered, compute, computeTasks).commit()).isNotBlank();
            if (halo) {
                assertThat(originalHaloInputPublications(recovered, previous)).isEqualTo(retainedInputs);
            }
        }
    }

    private static ProcessMetaAuthority.Shuffle assertRecoveredStream(IndependentLocalProcesses processes,
            QueryCase selected, String key, String id, UUID event, int output, List<OriginalStageIssuanceBarrier.Issuance> previous,
            long previousFence, int compute, int computeTasks) throws Exception {
        var status = new AtomicReference<QueryStatusResponse>();
        ProcessMetaAuthority.Shuffle recovered;
        List<OriginalStageIssuanceBarrier.Issuance> admissions;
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
            recovered = processes.shuffle(id);
            assertThat(recovered.event()).isEqualTo(event);
            assertThat(recovered.currentFence()).isGreaterThan(previousFence);
            assertRecoveredAdmissions(recovered, id, output, previous, previousFence, compute, computeTasks);
            admissions = OriginalStageIssuanceBarrier.committedTasks(recovered, id);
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
                TemporalMatchWorkerProof.require(processes, id, compute, 12, admissions);
            }
            var history = processes.history(id);
            assertThat(history.admission().event()).isEqualTo(event);
            assertThat(history.retired()).contains(true);
            for (var delivery : processes.reports().deliveries()) {
                var report = delivery.report();
                if (!id.equals(report.queryId()) || report.canonicalTaskReport() == null) continue;
                var attempt = org.pangrova.protocol.v2.TaskReport.parseFrom(report.canonicalTaskReport()).getAttempt();
                assertThat(admissions).anyMatch(row -> row.workerId().equals(report.workerId())
                        && row.canonicalAttemptSha256().equals(Sha256Digests.sha256Hex(attempt.toByteArray())));
            }
            assertThat(processes.activeTenantReservations()).isZero();
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
        });
        assertThat(processes.reports().forwardingFailures()).isEmpty();
        return recovered;
    }

    private record AdaptivePublication(int stage, String registration, String commit) {}

    private static List<AdaptivePublication> originalHaloInputPublications(ProcessMetaAuthority.Shuffle proof,
            List<OriginalStageIssuanceBarrier.Issuance> previous) throws Exception {
        var stages = previous.stream().map(OriginalStageIssuanceBarrier.Issuance::stageId).distinct().sorted().toList();
        // The untouched temporal compute consumes exactly its two complete
        // original HASH producer registrations; successor must not replace either.
        assertThat(stages).hasSize(2);
        var inputs = new ArrayList<AdaptivePublication>(2);
        for (int stage : stages) {
            long producers = previous.stream().filter(task -> task.stageId() == stage)
                    .map(OriginalStageIssuanceBarrier.Issuance::partitionId).distinct().count();
            inputs.add(readAdaptivePublication(proof, stage, Math.toIntExact(producers)));
        }
        return List.copyOf(inputs);
    }

    private static AdaptivePublication observeAdaptiveJoin(IndependentLocalProcesses processes, ProcessMetaAuthority.Shuffle proof,
            String id, int output, List<OriginalStageIssuanceBarrier.Issuance> previous) throws Exception {
        var decision = Pattern.compile("event=shuffle_input_coalesced queryId=" + Pattern.quote(id)
                + " stageId=(\\d+) sourcePartitions=4 consumers=1 inputs=2");
        var match = decision.matcher(processes.coordinatorLog());
        assertThat(match.find()).as("Original two-input Native coalescing decision").isTrue();
        int stage = Integer.parseInt(match.group(1));
        assertThat(stage).isNotEqualTo(output);
        assertThat(previous.stream().filter(task -> task.stageId() == stage)).singleElement()
                .satisfies(task -> assertThat(task.partitionId()).isZero());
        return readAdaptivePublication(proof, stage, 1);
    }

    private static AdaptivePublication readAdaptivePublication(ProcessMetaAuthority.Shuffle proof, int stage, int producers)
            throws Exception {
        var witnesses = proof.evidence().getAllocationsList().stream()
                .filter(row -> row.getStage() == stage).toList();
        assertThat(witnesses).hasSize(1);
        var witness = witnesses.get(0);
        var retained = new AdaptivePublication(stage, HexFormat.of().formatHex(witness.getRegistration().toByteArray()),
                HexFormat.of().formatHex(witness.getPublication().toByteArray()));
        assertThat(retained.registration()).isNotBlank();
        assertThat(retained.commit()).isNotBlank();
        var mapper = JsonMapperFactory.shared();
        var registration = mapper.readTree(witness.getRegistration().newInput());
        assertThat(registration.path("producerCount").asInt()).isEqualTo(producers);
        assertThat(registration.path("publication").path("stageId").asInt()).isEqualTo(stage);
        var commit = mapper.readTree(witness.getPublication().newInput());
        assertThat(commit.path("contentSha256").asText()).matches("[0-9a-f]{64}");
        return retained;
    }

    private static void assertRecoveredAdmissions(ProcessMetaAuthority.Shuffle proof, String id, int output,
            List<OriginalStageIssuanceBarrier.Issuance> previous, long previousFence, int compute, int computeTasks) throws Exception {
        var admitted = OriginalStageIssuanceBarrier.committedTasks(proof, id);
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
}
