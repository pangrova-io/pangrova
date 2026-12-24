package org.pangrova.testing.integration.e2e.speculation;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.SourceSnapshotReport;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Runs public SQL through exact committed REMOTE shuffle ranges. */
@E2ETest
@ResourceLock("pangrova-shuffle-acceptance-aws-properties")
class RemoteShuffleSqlCoalescingE2ETest extends ContainerTestBase {
    private static final Logger LOG = LoggerFactory.getLogger(RemoteShuffleSqlCoalescingE2ETest.class);

    @Test
    void groupedSqlCoalescesFourCommittedPartitionsAndDrainsTheQuery() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                runQuery(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Local process diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void lateralSeriesOverStoredRangesRetainsPerRowBoundsAcrossWorkers() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                String table = "spec_catalog.default.series_ranges";
                processes.command("CREATE TABLE " + table + " (grp BIGINT, lo BIGINT, hi BIGINT, inc BIGINT)",
                        ResultProtocol.GRPC_TLS);
                for (String row : List.of("(1,1,3,1)", "(2,4,2,1)", "(3,8,9,1)", "(4,12,9,-2)")) {
                    processes.command("INSERT INTO " + table + " VALUES " + row, ResultProtocol.GRPC_TLS);
                }
                processes.startSecondWorker();
                var result = processes.query("SELECT r.grp, SUM(s.n) AS total FROM " + table + " AS r "
                        + "CROSS JOIN LATERAL TABLE(GENERATE_SERIES(r.lo,r.hi,r.inc)) AS s(n) "
                        + "GROUP BY r.grp ORDER BY r.grp", ResultProtocol.GRPC_TLS);
                assertThat(resultRows(result.output())).containsExactly(
                        List.of("1", "6"), List.of("3", "17"), List.of("4", "22"));
                Awaitility.await("lateral series releases both producers").atMost(Duration.ofSeconds(30))
                        .untilAsserted(() -> {
                            assertThat(releasedWorkers(processes, result.queryId()))
                                    .contains("local-worker-1", "local-worker-2");
                            assertThat(processes.status(result.queryId()).drained()).isTrue();
                            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
                            assertThat(processes.activeTenantReservations()).isZero();
                        });
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                LOG.info("event=lateral_series_verified queryId={} result={}", result.queryId(), resultRows(result.output()));
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Lateral series diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void temporalV2RequiresEveryOriginalMatchProducerAndSupportsAHotGroupBeyondV1() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                var protocol = ResultProtocol.GRPC_TLS;
                String frames = "spec_catalog.default.temporal_v2_frames";
                String observations = "spec_catalog.default.temporal_v2_observations";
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
                processes.startSecondWorker();
                String match = " FROM " + frames + " r LEFT ASOF JOIN " + observations + " o"
                        + " MATCH_CONDITION (r.event_ns >= o.event_ns) ON r.episode = o.episode"
                        + " TOLERANCE_NS 5 TIE_BREAK BY (o.seq, o.obs_id) MODE NEAREST"
                        + " RESOURCE_BUDGET (100000, 83886080)";
                String query = "SELECT r.id, COALESCE(o.obs_id,-1) AS matched" + match;
                verifyCompleteTemporalPublication(processes, protocol, query);

                // 70,000 references in ONE exact group exceed the V1 task row cap:
                // horizontal hashing cannot split the group and must not hide the bound.
                processes.command("INSERT INTO " + frames
                        + " SELECT CAST(77 AS BIGINT), n, n + 100000 FROM GENERATE_SERIES(1,70000) AS s(n)", protocol);
                processes.command("INSERT INTO " + observations + " VALUES (77,1,0,7701)", protocol);
                String hot = "SELECT COUNT(*) AS n, SUM(CASE WHEN o.obs_id=7701 THEN 1 ELSE 0 END) AS matches"
                        + " FROM (SELECT * FROM " + frames + " WHERE episode=77) r LEFT ASOF JOIN"
                        + " (SELECT * FROM " + observations + " WHERE episode=77) o"
                        + " MATCH_CONDITION (r.event_ns >= o.event_ns) ON r.episode = o.episode"
                        + " TOLERANCE_NS 80000 TIE_BREAK BY (o.seq, o.obs_id)";
                var v1 = processes.executeSql(hot, protocol);
                assertThat(v1.exitCode()).isNotZero();
                var v2 = processes.query(hot + " RESOURCE_BUDGET (100000, 100663296)", protocol);
                assertThat(resultRows(v2.output())).containsExactly(List.of("70000", "70000"));
                Awaitility.await("hot group releases the original external publication").atMost(Duration.ofSeconds(60))
                        .untilAsserted(() -> assertThat(processes.status(v2.queryId()).drained()).isTrue());

                // A duplicate in an unrelated group must fail even if all preceding
                // reference rows were matchable. The final OUTPUT is never issued.
                processes.command("INSERT INTO " + observations + " VALUES (99,100,0,9901),(99,100,0,9901)", protocol);
                var seen = processes.reports().deliveries().stream().map(delivery -> delivery.report().queryId())
                        .collect(Collectors.toSet());
                var failed = processes.executeSql(query, protocol);
                assertThat(failed.exitCode()).isNotZero();
                var failedQuery = new java.util.concurrent.atomic.AtomicReference<String>();
                Awaitility.await("actual failed match producer").atMost(Duration.ofSeconds(60))
                        .untilAsserted(() -> {
                            var candidates = processes.reports().deliveries().stream()
                                    .map(delivery -> delivery.report()).filter(report -> !seen.contains(report.queryId()))
                                    .filter(report -> report.stageId() == 1 && "FAILED".equals(report.state()))
                                    .map(report -> report.queryId()).distinct().toList();
                            assertThat(candidates).hasSize(1);
                            failedQuery.set(candidates.get(0));
                        });
                var failedStatus = processes.status(failedQuery.get());
                assertThat(failedStatus.resultEndpoint()).isNull();
                assertThat(failedStatus.error()).isNotNull();
                assertThat(failedStatus.error().message()).contains("duplicate temporal observation identity");
                assertThat(processes.reports().deliveries().stream().map(delivery -> delivery.report())
                        .filter(report -> report.queryId().equals(failedQuery.get())))
                        .noneMatch(report -> report.stageId() == 0);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Temporal V2 remote diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void temporalV2TimeHaloSplitsOneHotGroupWithoutDuplicatingOrMissingReferences() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                var protocol = ResultProtocol.GRPC_TLS;
                String frames = "spec_catalog.default.temporal_halo_frames";
                String observations = "spec_catalog.default.temporal_halo_observations";
                processes.command("CREATE TABLE " + frames + " (episode BIGINT, event_ns BIGINT, id BIGINT)", protocol);
                processes.command("CREATE TABLE " + observations
                        + " (episode BIGINT, event_ns BIGINT, seq BIGINT, obs_id BIGINT)", protocol);
                processes.command("INSERT INTO " + frames + " VALUES "
                        + "(88,CAST('-9223372036854775808' AS BIGINT),8801),"
                        + "(88,CAST('-9223372036854775803' AS BIGINT),8802),"
                        + "(88,-10,8803),(88,0,8804),(88,CAST('9223372036854775807' AS BIGINT),8805),"
                        + "(88,NULL,8806),(NULL,0,8807)", protocol);
                processes.command("INSERT INTO " + observations + " VALUES "
                        + "(88,CAST('-9223372036854775807' AS BIGINT),0,8811),"
                        + "(88,CAST('-9223372036854775799' AS BIGINT),0,8812),"
                        + "(88,-12,1,8820),(88,-12,2,8821),(88,-8,0,8822),"
                        + "(88,-1,0,8831),(88,1,0,8832),(88,CAST('9223372036854775803' AS BIGINT),0,8841),"
                        + "(88,NULL,NULL,NULL)", protocol);
                processes.startSecondWorker();
                String relation = " FROM " + frames + " r LEFT ASOF JOIN " + observations + " o"
                        + " MATCH_CONDITION (r.event_ns >= o.event_ns) ON r.episode=o.episode"
                        + " TOLERANCE_NS 5 TIE_BREAK BY (o.seq,o.obs_id)";
                String query = "SELECT r.id,COALESCE(o.obs_id,-1) AS matched" + relation;
                String halo = " RESOURCE_BUDGET (100000,100663296) TIME_BUCKET_NS 10";
                var past = processes.query(query + halo, protocol);
                assertThat(resultRows(past.output())).containsExactlyInAnyOrder(
                        List.of("8801", "-1"), List.of("8802", "8811"), List.of("8803", "8820"),
                        List.of("8804", "8831"), List.of("8805", "8841"), List.of("8806", "-1"),
                        List.of("8807", "-1"));
                var nearest = processes.query(query + " MODE NEAREST" + halo, protocol);
                assertThat(resultRows(nearest.output())).containsExactlyInAnyOrder(
                        List.of("8801", "8811"), List.of("8802", "8811"), List.of("8803", "8820"),
                        List.of("8804", "8831"), List.of("8805", "8841"), List.of("8806", "-1"),
                        List.of("8807", "-1"));
                processes.command("INSERT INTO " + frames
                        + " SELECT CAST(77 AS BIGINT),n,n+100000 FROM GENERATE_SERIES(1,70000) AS s(n)", protocol);
                processes.command("INSERT INTO " + observations + " VALUES (77,1,0,7701)", protocol);
                String hot = "SELECT COUNT(*) AS n, COUNT(DISTINCT r.id) AS unique_ids,"
                        + " SUM(CASE WHEN o.obs_id=7701 THEN 1 ELSE 0 END) AS matches, MIN(r.id), MAX(r.id),"
                        + " SUM(CASE WHEN (r.id BETWEEN 100001 AND 100006 AND o.obs_id=7701)"
                        + " OR (r.id>100006 AND o.obs_id IS NULL) THEN 1 ELSE 0 END) AS exact_matches FROM (SELECT * FROM "
                        + frames + " WHERE episode=77) r LEFT ASOF JOIN (SELECT * FROM " + observations
                        + " WHERE episode=77) o MATCH_CONDITION (r.event_ns >= o.event_ns)"
                        + " ON r.episode=o.episode TOLERANCE_NS 5 TIE_BREAK BY (o.seq,o.obs_id)";
                // The unsplit single group exceeds the explicit V2 admission. With time
                // buckets the SAME reference roster consumes only its own home partition.
                var unsplit = processes.executeSql(hot + " RESOURCE_BUDGET (60000,100663296)", protocol);
                assertThat(unsplit.exitCode()).isNotZero();
                var splitExecution = observeJoinBeforeRetirement(processes, hot
                        + " RESOURCE_BUDGET (60000,100663296) TIME_BUCKET_NS 1000");
                var split = splitExecution.result();
                assertThat(resultRows(split.output(), 6)).containsExactly(
                        List.of("70000", "70000", "6", "100001", "170000", "70000"));
                Awaitility.await("both actual temporal Workers publish and drain the one hot group")
                        .atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
                            assertThat(processes.status(split.queryId()).drained()).isTrue();
                            TemporalMatchWorkerProof.require(processes, split.queryId(), null, 70000,
                                    splitExecution.admitted());
                        });
                processes.command("INSERT INTO " + observations + " VALUES (77,999,0,7710),(77,999,0,7710)",
                        protocol);
                assertThat(processes.executeSql(hot
                        + " RESOURCE_BUDGET (60000,100663296) TIME_BUCKET_NS 1000", protocol).exitCode()).isNotZero();
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Temporal halo diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyCompleteTemporalPublication(IndependentLocalProcesses processes,
            ResultProtocol protocol, String query) throws Exception {
        var previous = processes.reports().deliveries().stream()
                .map(delivery -> delivery.report().queryId()).collect(Collectors.toSet());
        record Held(String queryId, String worker, String taskId) {}

        var captured = new CompletableFuture<Held>();
        // The V2 planner constructs OUTPUT stage 0 from the explicit complete
        // boundary at the temporal relation; its match producer is stage 1.
        // Hold one exact successful report, never a synthetic result or timeout.
        try (var held = processes.reports().holdReports(report -> {
            if (report.stageId() != 1 || !"FINISHED".equals(report.state())
                    || previous.contains(report.queryId())) {
                return false;
            }
            captured.complete(new Held(report.queryId(), report.workerId(), report.taskId()));
            return captured.join().taskId().equals(report.taskId());
        })) {
            var executor = ManagedExecutorFactory.newSingleThreadExecutor("temporal-v2-publication");
            try {
                var future = executor.submit(() -> processes.query(query, protocol));
                Awaitility.await("another actual match Worker has completed").atMost(Duration.ofSeconds(90))
                        .untilAsserted(() -> {
                            if (future.isDone()) future.get();
                            assertThat(captured.isDone()).isTrue();
                            var witness = captured.get();
                            assertThat(processes.reports().deliveries()).anySatisfy(delivery -> {
                                var report = delivery.report();
                                assertThat(report.queryId()).isEqualTo(witness.queryId());
                                assertThat(report.stageId()).isEqualTo(1);
                                assertThat(report.workerId()).isNotEqualTo(witness.worker());
                                assertThat(report.state()).isEqualTo("FINISHED");
                                assertThat(delivery.response().get()).isNotNull();
                                assertThat(delivery.response().get().statusCode()).isEqualTo(200);
                            });
                        });
                var witness = captured.get();
                assertThat(processes.status(witness.queryId()).resultEndpoint()).isNull();
                assertThat(OriginalStageIssuanceBarrier.committedTasks(processes.metadataDataSource(),
                        witness.queryId())).noneMatch(task -> task.stageId() == 0);
                // The successful execution retires its journal on drain. Capture every original
                // match admission while the final output report is still in flight.
                var terminal = new CompletableFuture<String>();
                List<OriginalStageIssuanceBarrier.Issuance> admissions;
                try (var heldOutput = processes.reports().holdReports(report -> {
                    if (!witness.queryId().equals(report.queryId()) || report.stageId() != 0
                            || !"FINISHED".equals(report.state())) return false;
                    terminal.complete(report.queryId());
                    return true;
                })) {
                    held.close();
                    Awaitility.await("temporal output before journal retirement").atMost(Duration.ofSeconds(90))
                            .until(() -> {
                                if (future.isDone()) future.get();
                                return terminal.isDone();
                            });
                    admissions = OriginalStageIssuanceBarrier.committedTasks(processes.metadataDataSource(),
                            witness.queryId());
                }
                var result = future.get(90, TimeUnit.SECONDS);
                assertThat(result.queryId()).isEqualTo(witness.queryId());
                var expected = new java.util.ArrayList<List<String>>();
                for (int group = 1; group <= 4; group++) {
                    long id = group * 100L;
                    expected.add(List.of(Long.toString(id), Long.toString(id)));
                    expected.add(List.of(Long.toString(id + 1), Long.toString(id + 2)));
                    expected.add(List.of(Long.toString(id + 2), "-1"));
                }
                assertThat(resultRows(result.output())).containsExactlyInAnyOrderElementsOf(expected);
                Awaitility.await("original publication drains").atMost(Duration.ofSeconds(30))
                        .untilAsserted(() -> {
                            assertThat(processes.status(result.queryId()).drained()).isTrue();
                            TemporalMatchWorkerProof.require(processes, result.queryId(), 1, 12, admissions);
                            assertThat(releasedWorkers(processes, result.queryId()))
                                    .contains("local-worker-1", "local-worker-2");
                            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
                        });
            } finally {
                held.close();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(35, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test
    void temporalV2CoordinatorLossCannotPublishAnUncommittedMatchCohort() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                var protocol = ResultProtocol.GRPC_TLS;
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                String frames = "spec_catalog.default.temporal_fault_frames";
                String observations = "spec_catalog.default.temporal_fault_observations";
                processes.command("CREATE TABLE " + frames + " (episode BIGINT, event_ns BIGINT, id BIGINT)", protocol);
                processes.command("CREATE TABLE " + observations
                        + " (episode BIGINT, event_ns BIGINT, seq BIGINT, obs_id BIGINT)", protocol);
                for (int group = 1; group <= 4; group++) {
                    processes.command("INSERT INTO " + frames + " VALUES (" + group + ",10," + group + ")", protocol);
                    processes.command("INSERT INTO " + observations + " VALUES (" + group + ",8,0," + group + ")", protocol);
                }
                processes.startSecondWorker();
                String sql = "SELECT r.id, o.obs_id FROM " + frames + " r LEFT ASOF JOIN " + observations + " o"
                        + " MATCH_CONDITION (r.event_ns >= o.event_ns) ON r.episode = o.episode"
                        + " TOLERANCE_NS 5 TIE_BREAK BY (o.seq, o.obs_id)"
                        + " RESOURCE_BUDGET (100000, 83886080)";
                var previous = processes.reports().deliveries().stream()
                        .map(delivery -> delivery.report().queryId()).collect(Collectors.toSet());
                var witness = new CompletableFuture<String>();
                try (var hold = processes.reports().holdReports(report -> {
                    if (report.stageId() != 1 || !"FINISHED".equals(report.state())
                            || previous.contains(report.queryId())) return false;
                    witness.complete(report.taskId());
                    // Retransmission must not escape the held original attempt.
                    return witness.join().equals(report.taskId());
                })) {
                    String queryId = processes.submit(sql);
                    Awaitility.await("original match task has finished but not been admitted")
                            .atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
                                assertThat(witness.isDone()).isTrue();
                                assertThat(processes.reports().deliveries()).anyMatch(delivery ->
                                        queryId.equals(delivery.report().queryId())
                                                && witness.join().equals(delivery.report().taskId())
                                                && delivery.response().get() == null);
                            });
                    var original = OriginalStageIssuanceBarrier.committedTasks(processes.metadataDataSource(), queryId);
                    assertThat(original).anyMatch(task -> task.stageId() == 1 && task.taskId().equals(witness.join()));
                    assertThat(original).noneMatch(task -> task.stageId() == 0);
                    assertThat(processes.status(queryId).resultEndpoint()).isNull();
                    // The real owner crashes while the publication remains incomplete. Preserve
                    // the original Worker installations, journal, object store and Shuffle service.
                    processes.restartStageCoordinatorKeepingWorkers(() -> {
                        assertThat(OriginalStageIssuanceBarrier.committedTasks(processes.metadataDataSource(), queryId))
                                .noneMatch(task -> task.stageId() == 0);
                    });
                    hold.close();
                    Awaitility.await("original query retires without a partial result")
                            .atMost(Duration.ofSeconds(90)).untilAsserted(() -> {
                                var originalStatus = processes.status(queryId);
                                assertThat(originalStatus.state()).isEqualTo("FAILED");
                                assertThat(originalStatus.resultEndpoint()).isNull();
                                assertThat(originalStatus.drained()).isTrue();
                                assertThat(OriginalStageIssuanceBarrier.committedTasks(processes.metadataDataSource(), queryId))
                                        .noneMatch(task -> task.stageId() == 0);
                                assertThat(processes.activeTenantReservations()).isZero();
                                assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
                            });
                    var freshExecution = observeJoinBeforeRetirement(processes, sql);
                    var fresh = freshExecution.result();
                    assertThat(fresh.queryId()).isNotEqualTo(queryId);
                    assertThat(resultRows(fresh.output())).containsExactlyInAnyOrder(
                            List.of("1", "1"), List.of("2", "2"), List.of("3", "3"), List.of("4", "4"));
                    Awaitility.await("fresh original match partitions release").atMost(Duration.ofSeconds(60))
                            .untilAsserted(() -> {
                                assertThat(processes.status(fresh.queryId()).drained()).isTrue();
                                TemporalMatchWorkerProof.require(processes, fresh.queryId(), 1, 4,
                                        freshExecution.admitted());
                            });
                }
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Temporal V2 crash diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void fullHashJoinCoalescesBothInputsWithoutLosingDuplicatesOrUnmatchedRows() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                verifyFullJoin(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Local process diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void threeInputJoinRetainsOuterRowsAndDuplicatesAcrossRemoteStages() throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                verifyThreeInputs(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Three-input shuffle diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyThreeInputs(IndependentLocalProcesses processes) throws Exception {
        processes.startCoordinatorAndFirstWorker();
        processes.createSourceCatalog();
        String left = "spec_catalog.default.remote_three_left";
        String right = "spec_catalog.default.remote_three_right";
        String dimension = "spec_catalog.default.remote_three_dimension";
        seedJoinInput(processes, left, 100, 2);
        seedJoinInput(processes, right, 200, 3);
        seedJoinInput(processes, dimension, 300, 2);
        processes.startSecondWorker();

        var result = processes.query("""
                SELECT COALESCE(l.payload, 0) AS lp, COALESCE(r.payload, 0) AS rp, COALESCE(d.payload, 0) AS dp
                FROM %s l FULL OUTER JOIN %s r ON l.id = r.id
                LEFT JOIN %s d ON COALESCE(l.id, r.id) = d.id
                ORDER BY lp, rp, dp
                """.formatted(left, right, dimension), ResultProtocol.GRPC_TLS);
        assertThat(resultRows(result.output(), 3)).containsExactly(
                List.of("0", "203", "0"), List.of("0", "204", "0"),
                List.of("101", "201", "301"), List.of("101", "201", "302"),
                List.of("101", "202", "301"), List.of("101", "202", "302"),
                List.of("102", "201", "301"), List.of("102", "201", "302"),
                List.of("102", "202", "301"), List.of("102", "202", "302"),
                List.of("103", "0", "303"), List.of("104", "0", "0"));

        Awaitility.await("three-input Shuffle and all Native attempts released").atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> {
                    assertThat(processes.status(result.queryId()).drained()).isTrue();
                    assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
                    assertThat(processes.activeTenantReservations()).isZero();
                    assertThat(releasedWorkers(processes, result.queryId()))
                            .contains("local-worker-1", "local-worker-2");
                    var reports = successfulReleasedReports(processes, result.queryId());
                    var sources = reports.stream()
                            .flatMap(report -> report.getCoverage().getSourceSnapshotsList().stream())
                            .toList();
                    assertThat(sources).extracting(SourceSnapshotReport::getSourceId)
                            .contains(left, right, dimension);
                    assertThat(sources).allSatisfy(source -> {
                        assertThat(source.getSnapshotId()).isNotBlank();
                        assertThat(source.getCompletedWorkUnits()).isEqualTo(source.getExpectedWorkUnits());
                    });
                    assertThat(reports.stream()
                            .filter(report -> report.getNativeTaskStats().getShufflePayloadBytes() > 0)
                            .map(report -> report.getAttempt().getStageId()).distinct().count()).isGreaterThan(1);
                });
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private static List<TaskReport> successfulReleasedReports(IndependentLocalProcesses processes, String queryId)
            throws com.google.protobuf.InvalidProtocolBufferException {
        var reports = new java.util.ArrayList<TaskReport>();
        for (var delivery : processes.reports().deliveries()) {
            var report = delivery.report();
            var response = delivery.response().get();
            if (!queryId.equals(report.queryId()) || report.canonicalTaskReport() == null
                    || response == null || response.statusCode() != 200) continue;
            var canonical = TaskReport.parseFrom(report.canonicalTaskReport());
            if (canonical.getState() == TaskState.TASK_STATE_FINISHED
                    && canonical.getExecutionDrainState() == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED) {
                reports.add(canonical);
            }
        }
        return reports;
    }

    @ParameterizedTest
    @CsvSource({"iceberg,BIGINT", "iceberg,INTEGER",
            "paimon,BIGINT", "paimon,INTEGER", "paimon,SMALLINT", "paimon,TINYINT"})
    void selectiveBuildUsesHashExchangeWithRemoteShuffle(String connector, String keyType) throws Exception {
        try (var processes = IndependentLocalProcesses.remoteShuffle()) {
            try {
                verifySelectiveBuild(processes, connector, keyType);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Local process diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifySelectiveBuild(IndependentLocalProcesses processes, String connector, String keyType)
            throws Exception {
        String catalog = "iceberg".equals(connector) ? "spec_catalog" : "filter_paimon";
        processes.allowCatalog(catalog);
        processes.startCoordinatorAndFirstWorker();
        var protocol = ResultProtocol.GRPC_TLS;
        processes.createSourceCatalog();
        if ("paimon".equals(connector)) {
            String warehouse = processes.warehouse().resolve(connector).toString().replace("'", "''");
            processes.command("CREATE CATALOG " + catalog + " USING " + connector
                    + " WITH ('warehouse'='" + warehouse + "')", protocol);
            processes.command("CREATE SCHEMA IF NOT EXISTS " + catalog + ".default", protocol);
        }
        String probe = catalog + ".default.remote_selective_probe";
        String build = "spec_catalog.default.remote_selective_build";
        processes.command("CREATE TABLE " + probe + " (id " + keyType + ", payload BIGINT) PARTITIONED BY (id)", protocol);
        processes.command("CREATE TABLE " + build + " (id " + keyType + ")", protocol);
        var rows = IntStream.range(-20, 20).mapToObj(id -> "(" + id + "," + (100 + id) + ")")
                .collect(Collectors.joining(","));
        processes.command("INSERT INTO " + probe + " VALUES " + rows, protocol);
        if ("paimon".equals(connector)) {
            // Paimon exposes snapshot record count and keeps physical size and unit count unknown at bind time.
            processes.command("INSERT INTO " + probe + " SELECT CAST(-20 AS " + keyType
                    + "), n FROM GENERATE_SERIES(1000, 1000999) AS filler(n)", protocol);
        }
        if ("paimon".equals(connector)) {
            // The remote hash path needs more than one independently scannable unit.
            for (String key : List.of("-19", "-19", "15", "NULL")) {
                processes.command("INSERT INTO " + build + " VALUES (" + key + ")", protocol);
            }
        } else {
            processes.command("INSERT INTO " + build + " VALUES (-19),(-19),(15),(NULL)", protocol);
        }
        processes.startSecondWorker();

        // Iceberg stores narrow declared integers as INTEGER. Bind the produced
        // key to the real Paimon width before using its summary as a scan filter.
        String buildInput = "paimon".equals(connector)
                ? "(SELECT CAST(id AS " + keyType + ") AS id FROM " + build + ")" : build;
        var result = processes.query("SELECT p.id, p.payload FROM " + probe + " p JOIN " + buildInput
                + " b ON p.id = b.id ORDER BY p.id", protocol);
        assertThat(resultRows(result.output())).containsExactly(List.of("-19", "81"), List.of("-19", "81"),
                List.of("15", "115"));
        Awaitility.await("remote selective join fully drains").atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(processes.status(result.queryId()).drained()).isTrue();
            assertThat(releasedWorkers(processes, result.queryId())).isNotEmpty();
            assertThat(processes.activeTenantReservations()).isZero();
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
        });
        var ranges = processes.reports().deliveries().stream()
                .filter(delivery -> result.queryId().equals(delivery.report().queryId()))
                .map(delivery -> delivery.report().terminalEvidence())
                .filter(java.util.Objects::nonNull)
                .flatMap(evidence -> evidence.report().getNativeTaskStats().getBuildKeySummariesList().stream())
                .flatMap(summary -> summary.getRangesList().stream())
                .distinct().toList();
        assertThat(ranges).hasSize(2).allMatch(range -> range.getMinimum() == range.getMaximum());
        assertThat(ranges).extracting(range -> range.getMinimum()).containsExactlyInAnyOrder(-19L, 15L);
        LOG.info(
                "event=selective_remote_shuffle connector={} keyType={} rows={} exactRanges={}",
                connector, keyType, resultRows(result.output()).size(), ranges);
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private static void verifyFullJoin(IndependentLocalProcesses processes) throws Exception {
        processes.startCoordinatorAndFirstWorker();
        processes.createSourceCatalog();
        String left = "spec_catalog.default.coalesced_join_left";
        String right = "spec_catalog.default.coalesced_join_right";
        seedJoinInput(processes, left, 100, 2);
        seedJoinInput(processes, right, 200, 3);
        processes.startSecondWorker();

        var execution = observeJoinBeforeRetirement(processes,
                "SELECT COALESCE(l.payload, 0) AS lp, COALESCE(r.payload, 0) AS rp "
                        + "FROM " + left + " l FULL OUTER JOIN " + right + " r ON l.id = r.id ORDER BY lp, rp");
        var result = execution.result();
        assertThat(resultRows(result.output())).containsExactly(
                List.of("0", "203"), List.of("0", "204"), List.of("101", "201"), List.of("101", "202"),
                List.of("102", "201"), List.of("102", "202"), List.of("103", "0"), List.of("104", "0"));

        var decision = Pattern.compile("event=shuffle_input_coalesced queryId=" + Pattern.quote(result.queryId())
                + " stageId=(\\d+) sourcePartitions=4 consumers=1 inputs=2");
        Awaitility.await("one aligned join consumer and full drain").atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            var matcher = decision.matcher(processes.coordinatorLog());
            assertThat(matcher.find()).isTrue();
            int joinStage = Integer.parseInt(matcher.group(1));
            assertThat(releasedStagePartitions(processes, result.queryId(), joinStage)).containsExactly(0);
            assertOriginalJoinIssuance(processes, result.queryId(), joinStage, execution.admitted());
            assertThat(releasedWorkers(processes, result.queryId())).contains("local-worker-1", "local-worker-2");
            assertThat(processes.status(result.queryId()).drained()).isTrue();
            assertThat(processes.activeTenantReservations()).isZero();
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
        });
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private record JoinExecution(IndependentLocalProcesses.QueryResult result,
            List<OriginalStageIssuanceBarrier.Issuance> admitted) { }

    // JdbcExecutionRetirement deletes the task journal on drain. Observe it while the final
    // output report is in flight, then compare those sealed attempts to the actual released reports.
    private static JoinExecution observeJoinBeforeRetirement(IndependentLocalProcesses processes, String sql)
            throws Exception {
        var previous = processes.reports().deliveries().stream()
                .map(delivery -> delivery.report().queryId()).collect(Collectors.toSet());
        var terminal = new CompletableFuture<String>();
        try (var held = processes.reports().holdReports(report -> {
            if (report.stageId() != 0 || !"FINISHED".equals(report.state())
                    || previous.contains(report.queryId())) return false;
            terminal.complete(report.queryId());
            return true;
        })) {
            var client = ManagedExecutorFactory.newSingleThreadExecutor("observe-join-issuance");
            try {
                var future = client.submit(() -> processes.query(sql, ResultProtocol.GRPC_TLS));
                Awaitility.await("final output report before query retirement").atMost(Duration.ofSeconds(90))
                        .until(() -> {
                            if (future.isDone()) future.get();
                            return terminal.isDone();
                        });
                var id = terminal.get();
                var admitted = OriginalStageIssuanceBarrier.committedTasks(processes.metadataDataSource(), id);
                held.close();
                var result = future.get(90, TimeUnit.SECONDS);
                assertThat(result.queryId()).isEqualTo(id);
                return new JoinExecution(result, admitted);
            } finally {
                held.close();
                client.shutdownNow();
                assertThat(client.awaitTermination(35, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    private static void assertOriginalJoinIssuance(IndependentLocalProcesses processes, String queryId,
            int joinStage, List<OriginalStageIssuanceBarrier.Issuance> admitted) throws Exception {
        var consumer = admitted.stream().filter(task -> task.stageId() == joinStage).toList();
        var released = successfulReleasedReports(processes, queryId);
        assertThat(consumer).singleElement().satisfies(task -> {
            assertThat(task.partitionId()).isZero();
            assertThat(released).anySatisfy(report -> {
                var attempt = report.getAttempt();
                assertThat(attempt.getTaskId()).isEqualTo(task.taskId());
                assertThat(attempt.getPartitionId()).isEqualTo(task.partitionId());
                assertThat(attempt.getExecutionOwner().getFencingToken()).isEqualTo(task.ownerFence());
                var identity = attempt.getWorkerExecutionIdentity();
                assertThat(identity.getAdmissionDomainId()).isEqualTo(task.workerAdmissionDomain());
                assertThat(identity.getIncarnationId()).isEqualTo(task.workerIncarnation());
            });
        });
        assertThat(admitted).extracting(OriginalStageIssuanceBarrier.Issuance::taskId).doesNotHaveDuplicates();
    }

    static void seedJoinInput(IndependentLocalProcesses processes, String table, int base, int unmatched)
            throws Exception {
        processes.command("CREATE TABLE " + table + " (id BIGINT, payload BIGINT)", ResultProtocol.GRPC_TLS);
        var keys = List.of("1", "1", Integer.toString(unmatched), "NULL");
        for (int row = 0; row < keys.size(); row++) {
            processes.command("INSERT INTO " + table + " VALUES (" + keys.get(row) + "," + (base + row + 1) + ")",
                    ResultProtocol.GRPC_TLS);
        }
    }

    static List<List<String>> resultRows(String output) {
        return resultRows(output, 2);
    }

    private static List<List<String>> resultRows(String output, int columns) {
        return output.lines().filter(line -> line.startsWith("|")).skip(1)
                .map(line -> Arrays.stream(line.split("\\|", -1)).skip(1).limit(columns).map(String::trim).toList())
                .toList();
    }

    private static Set<Integer> releasedStagePartitions(IndependentLocalProcesses processes, String queryId, int stageId)
            throws com.google.protobuf.InvalidProtocolBufferException {
        var partitions = new HashSet<Integer>();
        for (var delivery : processes.reports().deliveries()) {
            var report = delivery.report();
            var response = delivery.response().get();
            if (!queryId.equals(report.queryId()) || report.canonicalTaskReport() == null
                    || response == null || response.statusCode() != 200) continue;
            var canonical = TaskReport.parseFrom(report.canonicalTaskReport());
            if (canonical.getAttempt().getStageId() == stageId && canonical.getState() == TaskState.TASK_STATE_FINISHED
                    && canonical.getExecutionDrainState() == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED) {
                partitions.add(canonical.getAttempt().getPartitionId());
            }
        }
        return partitions;
    }

    private static void runQuery(IndependentLocalProcesses processes) throws Exception {
        processes.startCoordinatorAndFirstWorker();
        processes.createSourceCatalog();
        String table = "spec_catalog.default.remote_coalescing";
        processes.command("CREATE TABLE " + table + " (grp BIGINT, id BIGINT)", ResultProtocol.GRPC_TLS);
        for (int partition = 0; partition < 4; partition++) {
            int key = partition * 10;
            processes.command("INSERT INTO " + table + " VALUES (0," + key + "),(1," + (key + 1)
                    + "),(1," + (key + 2) + "),(2," + (key + 3) + "),(3," + (key + 4) + ")",
                    ResultProtocol.GRPC_TLS);
        }
        processes.startSecondWorker();
        var result = processes.query("SELECT grp, COUNT(*) AS n FROM " + table + " GROUP BY grp ORDER BY grp",
                ResultProtocol.GRPC_TLS);
        assertThat(resultRows(result.output())).containsExactly(List.of("0", "4"), List.of("1", "8"), List.of("2", "4"), List.of("3", "4"));

        Awaitility.await("committed ranges and real query drain").atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(processes.coordinatorLog().lines()
                    .filter(line -> line.contains("event=shuffle_input_coalesced queryId=" + result.queryId())))
                    .anySatisfy(line -> assertThat(line).contains("sourcePartitions=4 consumers=1"));
            assertThat(releasedWorkers(processes, result.queryId()))
                    .contains("local-worker-1", "local-worker-2");
            assertThat(processes.status(result.queryId()).drained()).isTrue();
            assertThat(processes.activeTenantReservations()).isZero();
            try (var connection = processes.metadataDataSource().getConnection();
                    var statement = connection.prepareStatement(
                            "SELECT 1 FROM shuffle.shuffle_allocation WHERE query_id = ?")) {
                statement.setString(1, result.queryId());
                try (var rows = statement.executeQuery()) {
                    assertThat(rows.next()).isFalse();
                }
            }
            assertThat(processes.remoteShuffleObjectsReleased()).isTrue();
        });
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private static Set<String> releasedWorkers(IndependentLocalProcesses processes, String queryId)
            throws com.google.protobuf.InvalidProtocolBufferException {
        Set<String> workers = new HashSet<>();
        for (var delivery : processes.reports().deliveries()) {
            var report = delivery.report();
            var response = delivery.response().get();
            if (!queryId.equals(report.queryId()) || report.canonicalTaskReport() == null
                    || response == null || response.statusCode() != 200) continue;
            var canonical = TaskReport.parseFrom(report.canonicalTaskReport());
            if (canonical.getState() == TaskState.TASK_STATE_FINISHED
                    && canonical.getExecutionDrainState() == ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED) {
                workers.add(report.workerId());
            }
        }
        return workers;
    }
}
