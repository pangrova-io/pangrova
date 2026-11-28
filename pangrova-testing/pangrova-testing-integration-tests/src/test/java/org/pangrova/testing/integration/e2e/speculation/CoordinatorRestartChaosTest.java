package org.pangrova.testing.integration.e2e.speculation;

import com.fasterxml.jackson.databind.JsonNode;
import com.github.dockerjava.api.model.ExposedPort;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.QueryExecution;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.enums.QueryWaitTarget;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.persistence.coordination.postgresql.admission.JdbcClusterConcurrencySlots;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.PangrovaClusterContainer;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.transport.client.security.ResultTransportSecurity;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.ToxiproxyContainer;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Real service containers, with a durable journal and pass-through observation of actual task reports. */
@E2ETest
@Tag("chaos")
class CoordinatorRestartChaosTest extends ContainerTestBase {
    private static final String WORKER = "e2e-worker-1";
    private static final String WORKER_HOST = "worker-1";
    private static final int COORDINATOR_HTTP_PORT = 8080;
    private static final int WORKER_HTTP_PORT = 8081;
    private static final int WORKER_RESULT_PORT = 9090;
    private static final String WORKER_CONTROL_URL = "http://chaos-proxy:9090";
    private static final String CONFIG = "/opt/pangrova/config/";
    private static final Duration TIMEOUT = Duration.ofMinutes(3);

    @Test
    void journalAndExecutionRemainObservableAcrossProcessAndNetworkFailures(@TempDir Path workspace) throws Exception {
        String image = required("pangrova.e2e.image");
        String imageId = required("pangrova.e2e.image-id");
        String commit = required("pangrova.e2e.local.source-commit");
        assertThat(commit).matches("[0-9a-f]{40}");
        var dockerFactory = DockerClientFactory.instance();
        var docker = dockerFactory.client();
        var mappedResultAddress = InetAddress.getByName(dockerFactory.dockerHostIpAddress());
        var inspected = docker.inspectImageCmd(image).exec();
        assertThat(inspected.getId()).isEqualTo(imageId);
        assertThat(inspected.getConfig().getLabels()).containsEntry("org.opencontainers.image.revision", commit);

        try (var network = Network.newNetwork();
             var security = new ProcessSecurityAuthority(network);
             var reports = new ProcessStatusReportRelay();
             var tls = new TestTlsAuthority(workspace);
             var proxy = new ToxiproxyContainer(DockerImageName.parse("ghcr.io/shopify/toxiproxy:2.12.0"))
                     .withNetwork(network).withNetworkAliases("chaos-proxy");
             var cluster = new PangrovaClusterContainer(DockerImageName.parse(image), 1, network)) {
            security.start();
            var slots = new JdbcClusterConcurrencySlots(security.dataSource());
            Testcontainers.exposeHostPorts(security.postgresPort(), reports.port());
            proxy.start();
            var link = new ToxiproxyClient(proxy.getHost(), proxy.getControlPort()).createProxy("worker-control",
                    "0.0.0.0:9090", "host.testcontainers.internal:" + reports.port());
            var coordinatorIdentity = tls.issue("coordinator", "coordinator", false);
            var workerIdentity = tls.issueForMappedEndpoint(WORKER_HOST, WORKER_HOST, mappedResultAddress);
            var clientIdentity = tls.issue("result-client", "result-client", false);
            String secret = UUID.randomUUID().toString();
            String peerKey = UUID.randomUUID().toString();
            cluster.configureCoordinator(container -> configure(container, "coordinator",
                    coordinatorConfig(security.processJdbcUrl(), secret, peerKey), tls, coordinatorIdentity));
            cluster.configureWorkers((number, container) -> {
                reports.connect(coordinatorEndpoint(cluster.getCoordinator()));
                container.withEnv("PANGROVA_COORDINATOR_URL", WORKER_CONTROL_URL);
                container.addExposedPort(WORKER_RESULT_PORT);
                configure(container, "worker", workerConfig(secret), tls, workerIdentity);
            });
            cluster.start();
            var coordinator = cluster.getCoordinator();
            var worker = cluster.getWorkers().get(0);
            var mappedResult = new InetSocketAddress(mappedResultAddress, mappedPort(worker, WORKER_RESULT_PORT));
            assertThat(coordinator.getContainerInfo().getImageId()).isEqualTo(imageId);
            assertThat(worker.getContainerInfo().getImageId()).isEqualTo(imageId);
            var auth = ClientAuthentication.basic(ProcessSecurityAuthority.USER, ProcessSecurityAuthority.PASSWORD);
            var resultSecurity = new ResultTransportSecurity(
                    true, tls.root(), clientIdentity.certificateChain(), clientIdentity.privateKey());
            var base = coordinatorEndpoint(coordinator);
            var workersRequest = workerListRequest(base, auth);
            var observer = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
            try (var client = coordinatorClient(base, auth, resultSecurity)) {
                awaitWorker(observer, workersRequest, true);
                var completed = nativeQuery(client, mappedResult, reports, security);
                awaitTenantSlots(slots, 0);
                link.disable();
                try {
                    awaitWorker(observer, workersRequest, false);
                } finally {
                    link.enable();
                }
                awaitWorker(observer, workersRequest, true);

                // Hold the actual terminal task report before its delivery. The coordinator must still own RUNNING.
                String retryKey = UUID.randomUUID().toString();
                var keyed = keyedSubmission(base, auth, retryKey, "SELECT 21 + 21");
                SubmitQueryResponse workerLossReceipt;
                String lost;
                try (var held = reports.holdReports(report -> "FINISHED".equals(report.state()))) {
                    assertThatThrownBy(() -> observer.send(keyed, response -> {
                        assertThat(response.statusCode()).isEqualTo(200);
                        throw new UncheckedIOException(new IOException("fixture withheld accepted HTTP receipt"));
                    })).hasStackTraceContaining("fixture withheld accepted HTTP receipt");
                    workerLossReceipt = replaySubmission(observer, keyed);
                    lost = drainNativeQuery(client, mappedResult, client.resumeQuery(workerLossReceipt)).queryId();
                    assertAcceptedOnce(security, retryKey, lost);
                    var changed = observer.send(keyedSubmission(base, auth, retryKey, "SELECT 23"),
                            HttpResponse.BodyHandlers.ofString());
                    assertThat(changed.statusCode()).isEqualTo(409);
                    assertThat(changed.body()).doesNotContain(lost);
                    awaitNativeReport(reports, lost, false);
                    await("active query before Worker loss").atMost(TIMEOUT)
                            .untilAsserted(() -> assertState(client, lost, "RUNNING"));
                    docker.killContainerCmd(worker.getContainerId()).withSignal("KILL").exec();
                    awaitWorker(observer, workersRequest, false);
                    await("query fails after losing its only execution Worker").atMost(TIMEOUT).untilAsserted(() -> {
                        assertState(client, lost, "FAILED");
                        var failure = client.getQueryStatus(lost);
                        assertThat(failure.error()).isNotNull();
                        assertThat(failure.drained()).isFalse();
                        assertThat(journalState(security, lost)).isEqualTo("FAILED");
                        assertThat(slots.active(ProcessSecurityAuthority.TENANT)).isOne();
                    });
                }
                docker.startContainerCmd(worker.getContainerId()).exec();
                awaitWorker(observer, workersRequest, true);
                awaitWorkerRoute(coordinator);
                await("restarted Worker proves the previous exact attempt exited").atMost(TIMEOUT)
                        .untilAsserted(() -> {
                            var failure = client.getQueryStatus(lost);
                            assertThat(failure.state()).isEqualTo("FAILED");
                            assertThat(failure.drained()).isTrue();
                            assertThat(slots.active(ProcessSecurityAuthority.TENANT)).isZero();
                        });
                assertThat(replaySubmission(observer, keyed)).isEqualTo(workerLossReceipt);
                assertAcceptedOnce(security, retryKey, lost);
                assertThat(slots.active(ProcessSecurityAuthority.TENANT)).isZero();
                mappedResult = new InetSocketAddress(mappedResultAddress, mappedPort(worker, WORKER_RESULT_PORT));
                nativeQuery(client, mappedResult, reports, security);
                awaitTenantSlots(slots, 0);

                URI restartedBase;
                SubmitQueryResponse interrupted;
                try (var held = reports.holdReports(report -> "FINISHED".equals(report.state()))) {
                    interrupted = drainNativeQuery(client, mappedResult);
                    String active = interrupted.queryId();
                    var report = awaitNativeReport(reports, active, false);
                    assertState(client, active, "RUNNING");
                    assertThat(journalState(security, active)).isEqualTo("QUEUED");
                    assertIssuedTask(security, active, report.getAttempt().getTaskId());
                    awaitTenantSlots(slots, 1);

                    // The restarted Coordinator cannot prove the old Worker attempt exited while it is paused.
                    docker.pauseContainerCmd(worker.getContainerId()).exec();
                    try {
                        restartedBase = restartCoordinator(coordinator, observer, reports);
                        assertRecoveryPending(observer, restartedBase, auth, interrupted);
                        assertThat(journalState(security, active)).isEqualTo("QUEUED");
                        assertThat(slots.active(ProcessSecurityAuthority.TENANT)).isOne();
                    } finally {
                        docker.unpauseContainerCmd(worker.getContainerId()).exec();
                    }
                }
                try (var recovered = coordinatorClient(restartedBase, auth, resultSecurity)) {
                    assertRecovered(recovered, completed, "FINISHED", ResultDisposition.UNAVAILABLE);
                    assertThat(journalState(security, completed.queryId())).isEqualTo("FINISHED");
                    awaitWorker(observer, workerListRequest(restartedBase, auth), true);
                    var status = assertRecovered(recovered, interrupted, "FAILED", ResultDisposition.NONE);
                    assertThat(status.error()).isNotNull();
                    assertThat(journalState(security, interrupted.queryId())).isEqualTo("FAILED");
                    awaitTenantSlots(slots, 0);
                    nativeQuery(recovered, mappedResult, reports, security);
                    awaitTenantSlots(slots, 0);
                }
            }
        }
    }

    private static URI coordinatorEndpoint(GenericContainer<?> coordinator) {
        return URI.create("http://" + coordinator.getHost() + ":" + mappedPort(coordinator, COORDINATOR_HTTP_PORT));
    }

    private static int mappedPort(GenericContainer<?> process, int port) {
        // Docker can publish a new ephemeral port after restart. Testcontainers caches the startup inspection.
        var bindings = process.getCurrentContainerInfo().getNetworkSettings().getPorts().getBindings()
                .get(ExposedPort.tcp(port));
        assertThat(bindings).as("published TCP port %s on %s", port, process.getContainerId()).isNotEmpty();
        return Integer.parseInt(bindings[0].getHostPortSpec());
    }

    private static PangrovaRestClient coordinatorClient(URI endpoint, ClientAuthentication auth,
            ResultTransportSecurity resultSecurity) {
        return PangrovaRestClient.builder().coordinatorHost(endpoint.getHost()).coordinatorPort(endpoint.getPort())
                .authentication(auth).resultTransportSecurity(resultSecurity).build();
    }

    private static HttpRequest workerListRequest(URI endpoint, ClientAuthentication auth) {
        return HttpRequest.newBuilder(endpoint.resolve("/api/workers"))
                .header("Authorization", auth.authorizationHeader()).timeout(Duration.ofSeconds(5)).GET().build();
    }

    private static URI restartCoordinator(GenericContainer<?> process, HttpClient http, ProcessStatusReportRelay reports) {
        var docker = process.getDockerClient();
        String id = process.getContainerId();
        String previousStart = docker.inspectContainerCmd(id).exec().getState().getStartedAt();
        docker.killContainerCmd(id).withSignal("KILL").exec();
        docker.startContainerCmd(id).exec();
        URI base = coordinatorEndpoint(process);
        reports.reconnect(base);
        var health = HttpRequest.newBuilder(base.resolve("/v1/health")).timeout(Duration.ofSeconds(3)).GET().build();
        await("new Coordinator process serves the control plane").atMost(TIMEOUT).until(() -> {
            var state = docker.inspectContainerCmd(id).exec().getState();
            assertThat(state.getRunning()).as("Coordinator exit code %s, error %s",
                    state.getExitCodeLong(), state.getError()).isTrue();
            assertThat(state.getStartedAt()).isNotEqualTo(previousStart);
            HttpResponse<String> response;
            try {
                response = http.send(health, HttpResponse.BodyHandlers.ofString());
            } catch (java.io.IOException starting) {
                return false;
            }
            assertThat(response.statusCode()).as(response.body()).isIn(200, 503);
            JsonNode body = JsonMapperFactory.shared().readTree(response.body());
            assertThat(body.path("nodeType").asText()).isEqualTo("COORDINATOR");
            return body.path("checks").path("http").asBoolean()
                    && body.path("checks").path("transport").asBoolean();
        });
        return base;
    }

    private static SubmitQueryResponse nativeQuery(PangrovaRestClient client, InetSocketAddress mappedResult,
            ProcessStatusReportRelay reports, ProcessSecurityAuthority security) {
        var receipt = drainNativeQuery(client, mappedResult);
        String id = receipt.queryId();
        awaitNativeReport(reports, id, true);
        await("committed query " + id).atMost(TIMEOUT).untilAsserted(() -> {
            assertState(client, id, "FINISHED");
            assertThat(journalState(security, id)).isEqualTo("FINISHED");
        });
        return receipt;
    }

    private static SubmitQueryResponse drainNativeQuery(PangrovaRestClient client, InetSocketAddress mappedResult) {
        return drainNativeQuery(client, mappedResult,
                client.beginQuery("SELECT 21 + 21", Map.of("catalog", "spec_catalog")));
    }

    private static SubmitQueryResponse drainNativeQuery(PangrovaRestClient client, InetSocketAddress mappedResult,
            QueryExecution query) {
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
        assertThat(endpoint.host()).isEqualTo(WORKER_HOST);
        assertThat(endpoint.port()).isEqualTo(WORKER_RESULT_PORT);
        assertThat(endpoint.protocol()).isEqualTo(ResultProtocol.GRPC_TLS.value());
        var mappedEndpoint = new ResultEndpoint(mappedResult.getAddress().getHostAddress(), mappedResult.getPort(),
                endpoint.ticket(), endpoint.protocol());
        // Native terminal evidence requires a committed Flight EOF, even when the status report is held.
        try (var cursor = client.openResult(mappedEndpoint, deadline)) {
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
                Map.of("query", sql, "session_properties", Map.of("catalog", "spec_catalog")));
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

    private static void assertAcceptedOnce(ProcessSecurityAuthority security, String key, String id) throws Exception {
        try (var connection = security.dataSource().getConnection();
             var query = connection.prepareStatement("""
                     SELECT query_id FROM query_state_journal
                     WHERE principal = ? AND idempotency_key_digest = ?
                     """)) {
            query.setString(1, ProcessSecurityAuthority.USER);
            query.setString(2, QueryRequestFingerprint.keyDigest(key));
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString(1)).isEqualTo(id);
                assertThat(row.next()).isFalse();
            }
        }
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

    private static void assertIssuedTask(ProcessSecurityAuthority security, String id, String taskId) throws Exception {
        try (var connection = security.dataSource().getConnection();
             var query = connection.prepareStatement("""
                     SELECT count(*) FROM task_state_journal t JOIN execution_anchor a
                          ON t.query_id = a.execution_id AND t.owner_incarnation = a.owner_incarnation
                         AND t.owner_fencing_token = a.fencing_token
                     WHERE t.query_id = ? AND t.task_id = ? AND t.admission_seal IS NOT NULL
                     """)) {
            query.setString(1, id);
            query.setString(2, taskId);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getInt(1)).as("issued task for %s", id).isOne();
            }
        }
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

    private static String journalState(ProcessSecurityAuthority security, String id) throws Exception {
        try (var connection = security.dataSource().getConnection();
             var query = connection.prepareStatement(
                     "SELECT state FROM query_state_journal WHERE query_id = ? ORDER BY id DESC LIMIT 1")) {
            query.setString(1, id);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).as("durable row for %s", id).isTrue();
                return row.getString(1);
            }
        }
    }

    private static void awaitTenantSlots(JdbcClusterConcurrencySlots slots, int expected) {
        await("durable tenant reservation count reaches " + expected).atMost(TIMEOUT)
                .untilAsserted(() -> assertThat(slots.active(ProcessSecurityAuthority.TENANT)).isEqualTo(expected));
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

    private static void awaitWorkerRoute(GenericContainer<?> coordinator) throws Exception {
        // The Worker can register while the Coordinator JVM still caches a lookup failure from cancellation.
        var securityProperty = coordinator.execInContainer("sh", "-c",
                "sed -n 's/^networkaddress[.]cache[.]negative[.]ttl=//p' \"$JAVA_HOME/conf/security/java.security\"");
        assertThat(securityProperty.getExitCode()).as(securityProperty.getStderr()).isZero();
        long negativeCacheSeconds = Long.parseLong(securityProperty.getStdout().strip());
        assertThat(negativeCacheSeconds).isBetween(0L, TIMEOUT.toSeconds() - 1);
        String endpoint = "http://" + WORKER_HOST + ":" + WORKER_HTTP_PORT + "/v1/health";
        await("Worker is reachable from Coordinator through the negative DNS cache lifetime")
                .during(Duration.ofSeconds(negativeCacheSeconds)).atMost(TIMEOUT)
                .pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
                    var health = coordinator.execInContainer("curl", "--fail", "--silent", "--show-error",
                            "--max-time", "2", endpoint);
                    assertThat(health.getExitCode()).as(health.getStderr()).isZero();
                    assertThat(JsonMapperFactory.shared().readTree(health.getStdout()).path("nodeType").asText())
                            .isEqualTo("WORKER");
                });
    }

    private static void configure(GenericContainer<?> container, String role, String yaml,
            TestTlsAuthority tls, TestTlsAuthority.Identity identity) {
        String configFile = CONFIG + "chaos-" + role + ".yml";
        container.withCommand("start", role, "--config", configFile)
                .withEnv("PANGROVA_JAVA_OPTS", "-Xms128m -Xmx512m -XX:MaxDirectMemorySize=128m"
                        + " -Dpangrova.http.max-requests-per-minute=10000")
                .withCopyToContainer(Transferable.of(yaml, 0400), configFile)
                .withCopyToContainer(MountableFile.forHostPath(tls.root(), 0444), CONFIG + "root.pem")
                .withCopyToContainer(MountableFile.forHostPath(identity.certificateChain(), 0444), CONFIG + "role.pem")
                .withCopyToContainer(MountableFile.forHostPath(identity.privateKey(), 0400), CONFIG + "role-key.pem");
    }

    private static String coordinatorConfig(String jdbc, String secret, String peerKey) {
        return """
                coordinator:
                  id: e2e-coordinator
                  host: 0.0.0.0
                  port: %d
                  role: QUERY
                  internal-auth-secret: "%s"
                  query-peer-key: "%s"
                  ha:
                    enabled: false
                  admission:
                    state-directory: /opt/pangrova/data/coordinator-admission
                  transport:
                    advertised-host: coordinator
                    tls:
                      enabled: true
                      root-ca-path: /opt/pangrova/config/root.pem
                      certificate-chain-path: /opt/pangrova/config/role.pem
                      private-key-path: /opt/pangrova/config/role-key.pem
                  shuffle:
                    tls:
                      server-identity: coordinator
                metadata:
                  enabled: true
                  jdbc-url: "%s"
                  jdbc-username: pangrova
                  jdbc-password: pangrova_test
                security:
                  enabled: true
                  auth:
                    type: LDAP
                    properties:
                      ldap-url: ldap://spec-directory:389
                      base-dn: dc=pangrova,dc=org
                      user-dn-pattern: uid={0},dc=pangrova,dc=org
                tenant:
                  enabled: true
                """.formatted(COORDINATOR_HTTP_PORT, secret, peerKey, jdbc);
    }

    private static String workerConfig(String secret) {
        return """
                worker:
                  id: e2e-worker-1
                  host: 0.0.0.0
                  advertised-host: %s
                  port: %d
                  coordinator-url: "%s"
                  internal-auth-secret: "%s"
                  heartbeat-interval: 2s
                  admission:
                    state-directory: /opt/pangrova/data/worker-admission
                  transport:
                    port: %d
                    tls:
                      enabled: true
                      identity: %s
                      root-ca-path: /opt/pangrova/config/root.pem
                      certificate-chain-path: /opt/pangrova/config/role.pem
                      private-key-path: /opt/pangrova/config/role-key.pem
                  memory:
                    budget-bytes: 536870912
                    node-bytes: 1073741824
                  shuffle:
                    service:
                      spill-directory: /opt/pangrova/data
                  native:
                    cache:
                      enabled: false
                """.formatted(WORKER_HOST, WORKER_HTTP_PORT, WORKER_CONTROL_URL, secret, WORKER_RESULT_PORT, WORKER_HOST);
    }

    private static String required(String property) {
        String value = System.getProperty(property);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + property);
        return value;
    }
}
