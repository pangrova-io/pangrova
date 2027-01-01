package org.pangrova.testing.integration.e2e.speculation;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Packaged independent Meta processes, with a durable journal and pass-through observation of actual task reports. */
@E2ETest
@Tag("chaos")
class CoordinatorRestartChaosTest extends ContainerTestBase {
    private static final String WORKER = "local-worker-1";
    private static final Duration TIMEOUT = Duration.ofMinutes(3);

    @Test
    void journalAndExecutionRemainObservableAcrossProcessAndNetworkFailures() throws Exception {
        try (var processes = new IndependentLocalProcesses()) {
            processes.startCoordinatorAndFirstWorker();
            var reports = processes.reports();
            var auth = ClientAuthentication.basic(ProcessSecurityAuthority.USER, ProcessSecurityAuthority.PASSWORD);
            var base = URI.create("http://127.0.0.1:" + processes.coordinatorPort());
            var workersRequest = workerListRequest(base, auth);
            var observer = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
            try (var client = processes.coordinatorClientBuilder().build()) {
                awaitWorker(observer, workersRequest, true);
                var completed = nativeQuery(client, processes);
                awaitTenantSlots(processes, 0);
                // The Meta lease must expire if the Worker stops sending renewals. A fresh
                // incarnation is required after loss, even though its host and logical ID are unchanged.
                var initial = processes.pid(WORKER);
                signalWorker(processes, initial, "-STOP");
                try {
                    awaitWorker(observer, workersRequest, false);
                } finally {
                    processes.crashWorker(WORKER);
                }
                processes.replaceExitedWorker(WORKER);
                assertThat(processes.pid(WORKER)).isNotEqualTo(initial);
                awaitWorker(observer, workersRequest, true);

                // Hold the actual terminal task report before delivery. The Coordinator still owns RUNNING.
                String retryKey = UUID.randomUUID().toString();
                var keyed = keyedSubmission(base, auth, retryKey, "SELECT 21 + 21");
                SubmitQueryResponse workerLossReceipt;
                String lost;
                ProcessMetaAuthority.Admission original;
                try (var held = reports.holdReports(report -> "FINISHED".equals(report.state()))) {
                    assertThatThrownBy(() -> observer.send(keyed, response -> {
                        assertThat(response.statusCode()).isEqualTo(200);
                        throw new UncheckedIOException(new IOException("fixture withheld accepted HTTP receipt"));
                    })).hasStackTraceContaining("fixture withheld accepted HTTP receipt");
                    workerLossReceipt = replaySubmission(observer, keyed);
                    lost = drainNativeQuery(processes, client, client.resumeQuery(workerLossReceipt)).queryId();
                    assertAcceptedOnce(processes, retryKey, lost);
                    original = processes.history(lost).admission();
                    var changed = observer.send(keyedSubmission(base, auth, retryKey, "SELECT 23"),
                            HttpResponse.BodyHandlers.ofString());
                    assertThat(changed.statusCode()).isEqualTo(409);
                    assertThat(changed.body()).doesNotContain(lost);
                    assertOriginalOwner(processes, lost, awaitNativeReport(reports, lost, false));
                    await("active query before Worker loss").atMost(TIMEOUT)
                            .untilAsserted(() -> assertState(client, lost, "RUNNING"));
                    processes.crashWorker(WORKER);
                    awaitWorker(observer, workersRequest, false);
                    await("query fails after losing its only execution Worker").atMost(TIMEOUT).untilAsserted(() -> {
                        assertState(client, lost, "FAILED");
                        var failure = client.getQueryStatus(lost);
                        assertThat(failure.error()).isNotNull();
                        assertThat(failure.drained()).isFalse();
                        assertThat(journalState(processes, lost)).isEqualTo("FAILED");
                        assertThat(processes.activeTenantReservations()).isOne();
                    });
                }
                processes.replaceExitedWorker(WORKER);
                awaitWorker(observer, workersRequest, true);
                await("restarted Worker proves the previous exact attempt exited").atMost(TIMEOUT)
                        .untilAsserted(() -> {
                            var failure = client.getQueryStatus(lost);
                            assertThat(failure.state()).isEqualTo("FAILED");
                            assertThat(failure.drained()).isTrue();
                            assertThat(processes.activeTenantReservations()).isZero();
                        });
                assertThat(processes.history(lost).retired()).contains(true);
                assertThat(replaySubmission(observer, keyed)).isEqualTo(workerLossReceipt);
                assertAcceptedOnce(processes, retryKey, lost);
                assertThat(processes.history(lost).admission()).isEqualTo(original);
                assertThat(processes.activeTenantReservations()).isZero();
                nativeQuery(client, processes);
                awaitTenantSlots(processes, 0);

                SubmitQueryResponse interrupted;
                ProcessMetaAuthority.Admission admitted;
                try (var held = reports.holdReports(report -> "FINISHED".equals(report.state()))) {
                    interrupted = drainNativeQuery(processes, client);
                    String active = interrupted.queryId();
                    var report = awaitNativeReport(reports, active, false);
                    assertState(client, active, "RUNNING");
                    assertThat(journalState(processes, active)).isEqualTo("QUEUED");
                    assertOriginalOwner(processes, active, report);
                    admitted = processes.history(active).admission();
                    awaitTenantSlots(processes, 1);

                    // A paused Worker cannot confirm the old attempt exited to a restarted Coordinator.
                    long worker = processes.pid(WORKER);
                    long coordinator = processes.coordinatorPid();
                    signalWorker(processes, worker, "-STOP");
                    try {
                        processes.restartQueryCoordinatorAfterCrash(() -> { });
                        assertThat(processes.coordinatorPid()).isNotEqualTo(coordinator);
                        // During takeover only the original authenticated receipt can attest pending state.
                        assertRecoveryPending(observer, base, auth, interrupted);
                        assertThat(processes.activeTenantReservations()).isOne();
                    } finally {
                        signalWorker(processes, worker, "-CONT");
                    }
                }
                try (var recovered = processes.coordinatorClientBuilder().build()) {
                    assertRecovered(recovered, completed, "FINISHED", ResultDisposition.UNAVAILABLE);
                    assertThat(journalState(processes, completed.queryId())).isEqualTo("FINISHED");
                    awaitWorker(observer, workerListRequest(base, auth), true);
                    var status = assertRecovered(recovered, interrupted, "FAILED", ResultDisposition.NONE);
                    assertThat(status.error()).isNotNull();
                    assertThat(journalState(processes, interrupted.queryId())).isEqualTo("FAILED");
                    assertThat(processes.history(interrupted.queryId()).admission()).isEqualTo(admitted);
                    await("retired failed owner").atMost(TIMEOUT).untilAsserted(() ->
                            assertThat(processes.history(interrupted.queryId()).retired()).contains(true));
                    awaitTenantSlots(processes, 0);
                    nativeQuery(recovered, processes);
                    awaitTenantSlots(processes, 0);
                }
            }
        }
    }

    private static void signalWorker(IndependentLocalProcesses processes, long pid, String signal) throws Exception {
        assertThat(processes.pid(WORKER)).isEqualTo(pid);
        var owned = ProcessHandle.of(pid).orElseThrow();
        assertThat(owned.parent()).contains(ProcessHandle.current());
        assertThat(owned.isAlive()).isTrue();
        var command = new ProcessBuilder("/bin/kill", signal, Long.toString(pid)).start();
        assertThat(command.waitFor(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        assertThat(command.exitValue()).isZero();
    }

    private static HttpRequest workerListRequest(URI endpoint, ClientAuthentication auth) {
        return HttpRequest.newBuilder(endpoint.resolve("/api/workers"))
                .header("Authorization", auth.authorizationHeader()).timeout(Duration.ofSeconds(5)).GET().build();
    }

    private static SubmitQueryResponse nativeQuery(PangrovaRestClient client, IndependentLocalProcesses processes) {
        var reports = processes.reports();
        var receipt = drainNativeQuery(processes, client);
        String id = receipt.queryId();
        awaitNativeReport(reports, id, true);
        await("committed query " + id).atMost(TIMEOUT).untilAsserted(() -> {
            assertState(client, id, "FINISHED");
            assertThat(journalState(processes, id)).isEqualTo("FINISHED");
        });
        return receipt;
    }

    private static SubmitQueryResponse drainNativeQuery(IndependentLocalProcesses processes,
            PangrovaRestClient client) {
        return drainNativeQuery(processes, client,
                client.beginQuery("SELECT 21 + 21", Map.of()));
    }

    private static SubmitQueryResponse drainNativeQuery(IndependentLocalProcesses processes,
            PangrovaRestClient client, QueryExecution query) {
        long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
        String id = query.submission().queryId();
        assertThat(id).isNotBlank();
        assertThat(UUID.fromString(id).toString()).isEqualTo(id);
        QueryStatusResponse status;
        do {
            status = query.awaitStatus(QueryWaitTarget.RESULT_OR_TERMINAL, deadline);
            assertThat(status.error()).as("query %s before reading its result", id).isNull();
            assertThat(status.state()).as("query %s before reading its result", id)
                    .isNotIn("FAILED", "CANCELLED");
        } while (status.resultEndpoint() == null && !"FINISHED".equals(status.state()));
        assertThat(status.resultDisposition()).isEqualTo(ResultDisposition.STREAM);
        var endpoint = status.resultEndpoint();
        assertThat(endpoint).isNotNull();
        var registration = processes.stageWorkerRegistration();
        assertThat(endpoint.host()).isEqualTo(registration.httpHost());
        assertThat(endpoint.port()).isEqualTo(registration.resultServerPort());
        assertThat(endpoint.protocol()).isEqualTo(ResultProtocol.GRPC_TLS.value());
        // Native terminal evidence requires a committed Flight EOF, even when the status report is held.
        try (var cursor = client.openResult(endpoint, deadline)) {
            assertThat(cursor.next()).isTrue();
            assertThat(cursor.value(0)).isEqualTo(42);
            assertThat(cursor.next()).isFalse();
        }
        assertThat(query.submission().ownerEndpoint().routeTicket()).isNotBlank();
        return query.submission();
    }

    private static HttpRequest keyedSubmission(URI endpoint, ClientAuthentication authentication, String key,
            String sql) throws IOException {
        var body = JsonMapperFactory.shared().writeValueAsString(
                Map.of("query", sql, "session_properties", Map.of()));
        return HttpRequest.newBuilder(endpoint.resolve("/v1/query/submit"))
                .header("Authorization", authentication.authorizationHeader())
                .header("Idempotency-Key", key).header("Content-Type", "application/json")
                .timeout(TIMEOUT).POST(HttpRequest.BodyPublishers.ofString(body)).build();
    }

    private static SubmitQueryResponse replaySubmission(HttpClient client, HttpRequest request) throws Exception {
        var response = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
        return JsonMapperFactory.shared().readValue(response.body(), SubmitQueryResponse.class);
    }

    private static void assertAcceptedOnce(IndependentLocalProcesses processes, String key, String id)
            throws IOException {
        var original = processes.history(id).admission();
        assertThat(original.queryId()).isEqualTo(id);
        assertThat(original.explicitKey()).isTrue();
        assertThat(original.keyDigest()).isEqualTo(Sha256Digests.sha256Hex(key));
        assertThat(original.coordinator()).isEqualTo(processes.coordinatorId());
    }

    private static QueryStatusResponse assertRecovered(PangrovaRestClient client, SubmitQueryResponse receipt,
            String state, ResultDisposition disposition) {
        var status = client.resumeQuery(receipt)
                .awaitStatus(QueryWaitTarget.TERMINAL, System.currentTimeMillis() + TIMEOUT.toMillis());
        assertThat(status.queryId()).isEqualTo(receipt.queryId());
        assertThat(status.state()).isEqualTo(state);
        assertThat(status.recovered()).isTrue();
        assertThat(status.resultDisposition()).isEqualTo(disposition);
        assertThat(status.resultEndpoint()).isNull();
        return status;
    }

    private static void assertRecoveryPending(HttpClient http, URI endpoint, ClientAuthentication authentication,
            SubmitQueryResponse receipt) throws Exception {
        var request = HttpRequest.newBuilder(endpoint.resolve("/v1/query/" + receipt.queryId() + "/receipt-recovery"))
                .header("Authorization", authentication.authorizationHeader())
                .header(QueryOwnerEndpoint.ROUTE_HEADER, receipt.ownerEndpoint().routeTicket())
                .timeout(Duration.ofSeconds(5)).GET().build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(503);
        assertThat(JsonMapperFactory.shared().readTree(response.body()).path("error_code").asText())
                .isEqualTo("QUERY_RECOVERY_PENDING");
    }

    private static void assertOriginalOwner(IndependentLocalProcesses processes, String id, TaskReport report)
            throws IOException {
        var history = processes.history(id);
        assertThat(history.retired()).contains(false);
        var admitted = history.admission();
        var attempt = report.getAttempt();
        org.pangrova.protocol.execution.identity.TaskAttemptIdentity.requireValid(attempt);
        assertThat(attempt.getQueryOrJobId()).isEqualTo(admitted.queryId());
        assertThat(attempt.hasWorkerExecutionIdentity()).isTrue();
        var worker = org.pangrova.protocol.execution.identity.WorkerExecutionIdentity.from(
                attempt.getWorkerExecutionIdentity());
        assertThat(worker).isEqualTo(processes.stageWorkerRegistration().workerExecutionIdentity());
        var owner = attempt.getExecutionOwner();
        assertThat(owner.getOwnerId()).isEqualTo(admitted.coordinator());
        assertThat(owner.getOwnerIncarnation()).isEqualTo(admitted.incarnation());
        assertThat(owner.getFencingToken()).isEqualTo(admitted.fence());
    }

    private static void assertState(PangrovaRestClient client, String id, String state) {
        var status = client.getQueryStatus(id);
        assertThat(status.queryId()).isEqualTo(id);
        assertThat(status.state()).isEqualTo(state);
    }

    private static TaskReport awaitNativeReport(ProcessStatusReportRelay relay, String id, boolean acknowledged) {
        return await("exact Native task receipt for " + id).atMost(TIMEOUT).until(() -> {
            for (var observed : relay.deliveries()) {
                var report = observed.report();
                if (!id.equals(report.queryId()) || !WORKER.equals(report.workerId())
                        || !"FINISHED".equals(report.state()) || report.canonicalTaskReport() == null) continue;
                var nativeReport = TaskReport.parseFrom(report.canonicalTaskReport());
                assertThat(nativeReport.getAttempt().getTaskId()).isEqualTo(report.taskId());
                assertThat(nativeReport.getAttempt().getQueryOrJobId()).isEqualTo(id);
                assertThat(nativeReport.getState()).isEqualTo(TaskState.TASK_STATE_FINISHED);
                var response = observed.response().get();
                if (acknowledged ? response != null && response.statusCode() == 200 : response == null) {
                    return nativeReport;
                }
            }
            return null;
        }, java.util.Objects::nonNull);
    }

    private static String journalState(IndependentLocalProcesses processes, String id) throws IOException {
        return processes.history(id).state();
    }

    private static void awaitTenantSlots(IndependentLocalProcesses processes, int expected) {
        await("durable tenant reservation count reaches " + expected).atMost(TIMEOUT)
                .untilAsserted(() -> assertThat(processes.activeTenantReservations()).isEqualTo(expected));
    }

    private static void awaitWorker(HttpClient http, HttpRequest request, boolean active) {
        await("Worker " + WORKER + (active ? " has capacity" : " is dead or removed")).atMost(TIMEOUT)
                .pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
                    var response = http.send(request, HttpResponse.BodyHandlers.ofString());
                    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
                    JsonNode list = JsonMapperFactory.shared().readTree(response.body());
                    assertThat(list.isArray()).as(response.body()).isTrue();
                    if (!active && list.isEmpty()) return;
                    assertThat(list.size()).as(response.body()).isOne();
                    var worker = list.get(0);
                    assertThat(worker.path("workerId").asText()).isEqualTo(WORKER);
                    assertThat(worker.path("healthState").asText()).isEqualTo(active ? "ACTIVE" : "DEAD");
                    if (active) assertThat(worker.path("availableMemoryBytes").asLong()).isPositive();
                });
    }
}
