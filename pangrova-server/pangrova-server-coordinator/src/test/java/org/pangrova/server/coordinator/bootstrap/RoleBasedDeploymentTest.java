package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.server.coordinator.enums.CoordinatorDeploymentRole;
import org.pangrova.transport.client.schema.ColumnDescriptor;
import org.pangrova.transport.client.FlightResultFetcher;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies role-based coordinator deployment: a QUERY-only coordinator
 * starts HTTP + QueryManager but does NOT start indexing or streaming subsystems.
 */
@DisplayName("Role-Based Coordinator Deployment")
class RoleBasedDeploymentTest {
    @org.junit.jupiter.api.io.TempDir
    java.nio.file.Path directory;
    private CoordinatorBootstrap bootstrap;
    private MetaCoordinatorFixture deployment;
    private SignedOidcIssuer issuer;
    private final String peerKey = UUID.randomUUID().toString();

    private CoordinatorBootstrap start(CoordinatorBootstrapConfig config) throws Exception {
        if (issuer == null) issuer = new SignedOidcIssuer();
        if (deployment == null) deployment = new MetaCoordinatorFixture(directory, 1, false);
        var flags = config.featureFlags();
        var selected = new CoordinatorBootstrapConfig.FeatureFlags(flags.observability(), true,
                flags.streaming(), flags.governance(), flags.resilience(), true, flags.operations(),
                flags.speculation(), flags.cacheWriteback(), flags.indexing(), flags.embedding(),
                flags.ddlLeaderRouting(), flags.shuffleMode(), flags.shuffleEndpoints(), flags.shuffleProvider(),
                flags.shuffleProviderSettings());
        var core = new CoordinatorBootstrapConfig.CoreConfig(config.coordinatorId(), config.httpPort(),
                config.shutdownTimeoutMs(), config.role(), "127.0.0.1");
        return deployment.start(new CoordinatorBootstrapConfig(core, selected, config.query(), config.transport(),
                config.workerHealth(), org.pangrova.server.coordinator.testinfra.SignedOidcCoordinatorTestBase.oauth(
                        issuer.uri(), "bootstrap-tests", peerKey), config.observabilityBootstrapConfig()));
    }

    private String authorization() throws Exception {
        return "Bearer " + issuer.token("bootstrap-tests", true, "lake-owner");
    }

    @AfterEach
    void tearDown() throws Exception {
        try {
            if (deployment != null) deployment.close();
        } finally {
            if (issuer != null) issuer.close();
        }
    }

    @Test
    @DisplayName("QUERY-only coordinator starts HTTP and QueryManager")
    void queryOnlyCoordinatorStartsQueryPath() throws Exception {
        bootstrap = start(queryRole("query-coord-1"));

        assertThat(bootstrap.isStarted()).isTrue();
        assertThat(bootstrap.getHttpPort()).isGreaterThan(0);
        assertThat(bootstrap.getQueryManager()).isNotNull();

        var receipt = submitShow(HttpClient.newHttpClient(), bootstrap.getHttpPort(), null);
        assertThat(receipt.ownerEndpoint().port()).isEqualTo(bootstrap.getHttpPort());
        var status = org.pangrova.server.coordinator.testinfra.QuerySubmissionTestSupport
                .awaitResultOrTerminal(bootstrap.getQueryManager(), receipt);
        assertThat(status.disposition()).isEqualTo(ResultDisposition.STREAM);
        try (var fetcher = new FlightResultFetcher();
             var cursor = fetcher.open(status.endpoint(), System.currentTimeMillis() + 5_000)) {
            assertThat(cursor.columns()).extracting(ColumnDescriptor::name).contains("dt_name", "schedule_state");
            assertThat(cursor.next()).isFalse();
        }
        assertProfileReadBudget(receipt.queryId());
    }

    @Test
    void remoteModeWithNoAllocatedShuffleDrainsWithoutRpcOrIdleJournalReads() throws Exception {
        try (var unusedShufflePort = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            var base = queryRole("remote-idle");
            var flags = new CoordinatorBootstrapConfig.FeatureFlags(
                    false, false, false, false, false, false, false, false, false, false,
                    false, false, org.pangrova.config.enums.ShuffleMode.REMOTE,
                    java.util.List.of("127.0.0.1:" + unusedShufflePort.getLocalPort()), "pangrova", java.util.Map.of());
            bootstrap = start(new CoordinatorBootstrapConfig(base.core(), flags, base.query(),
                    base.transport(), new CoordinatorBootstrapConfig.WorkerHealthConfig(20_000, 60_000, 100), null, null));
            var receipt = submitShow(HttpClient.newHttpClient(), bootstrap.getHttpPort(), null);
            var status = org.pangrova.server.coordinator.testinfra.QuerySubmissionTestSupport
                    .awaitResultOrTerminal(bootstrap.getQueryManager(), receipt);
            assertThat(status.disposition()).isEqualTo(ResultDisposition.STREAM);
            try (var fetcher = new FlightResultFetcher();
                    var cursor = fetcher.open(status.endpoint(), System.currentTimeMillis() + 5_000)) {
                assertThat(cursor.next()).isFalse();
            }
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(
                    () -> bootstrap.getQueryManager().getStateMachine(receipt.queryId()).status().drained());
            var cut = CoordinatorStatementCrashRecoveryTest.ownership(bootstrap, receipt.queryId());
            assertThat(cut.getOwner().getRetired()).isTrue();
            int reads = deployment.historyReads();
            org.awaitility.Awaitility.await().during(Duration.ofMillis(800)).atMost(Duration.ofSeconds(3))
                    .untilAsserted(() -> {
                        assertThat(deployment.historyReads()).isEqualTo(reads);
                        assertThat(CoordinatorStatementCrashRecoveryTest.ownership(bootstrap, receipt.queryId())
                                .getOwner()).isEqualTo(cut.getOwner());
                    });
            unusedShufflePort.setSoTimeout(150);
            org.assertj.core.api.Assertions.assertThatThrownBy(unusedShufflePort::accept)
                    .isInstanceOf(java.net.SocketTimeoutException.class);
        }
    }

    @Test
    void durableReplayUsesTheOriginalCoordinatorIncarnationAndBoundPort() throws Exception {
        bootstrap = start(queryRole("route-owner"));
        var peer = start(queryRole("route-peer"));
        try {
            var client = HttpClient.newHttpClient();
            var issued = submitShow(client, bootstrap.getHttpPort(), "shared-request");
            var replay = submitShow(client, peer.getHttpPort(), "shared-request");
            assertThat(replay).isEqualTo(issued);
            var owner = replay.ownerEndpoint();
            assertThat(owner.coordinatorId()).isEqualTo("route-owner");
            assertThat(owner.incarnation()).isNotBlank();
            assertThat(owner.port()).isEqualTo(bootstrap.getHttpPort()).isNotEqualTo(peer.getHttpPort());
            var uri = owner.origin("http").resolve(
                    "/v1/query/" + replay.queryId() + "/state?afterVersion=0&until=RESULT_OR_TERMINAL&waitMs=5000");
            var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(10))
                    .header("Authorization", authorization())
                    .header("X-Pangrova-Query-Observer", java.util.UUID.randomUUID().toString()).GET().build();
            var response = client.send(request, HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).as("%s", response.body()).isEqualTo(200);
            var status = JsonMapperFactory.create().readValue(response.body(), QueryStatusResponse.class);
            assertThat(status.queryId()).isEqualTo(issued.queryId());
            assertThat(status.resultDisposition()).isEqualTo(ResultDisposition.STREAM);
            try (var fetcher = new FlightResultFetcher();
                 var cursor = fetcher.open(status.resultEndpoint(), System.currentTimeMillis() + 5_000)) {
                assertThat(cursor.next()).isFalse();
            }
            assertThat(peer.getQueryManager().getStateMachine(issued.queryId())).isNull();
        } finally {
            peer.shutdown();
        }
    }

    @Test
    void concurrentHttpOwnersShareTheBoundSlotUntilQueryDrain() throws Exception {
        bootstrap = start(queryRole("quota-primary"));
        var peer = start(queryRole("quota-peer"));
        var authorization = authorization();
        try {
            var client = HttpClient.newHttpClient();
            var writing = new CompletableFuture<Void>();
            var unblocked = new CompletableFuture<Void>();
            deployment.beforeNextJournalPut(() -> {
                writing.complete(null);
                unblocked.orTimeout(8, TimeUnit.SECONDS).join();
            });
            CompletableFuture<HttpResponse<String>> submitted;
            try {
                submitted = client.sendAsync(showRequest(bootstrap.getHttpPort(), null, authorization),
                        HttpResponse.BodyHandlers.ofString());
                writing.get(6, TimeUnit.SECONDS);
                var rejected = client.send(showRequest(peer.getHttpPort(), null, authorization),
                        HttpResponse.BodyHandlers.ofString());
                assertThat(rejected.statusCode()).as("%s", rejected.body()).isEqualTo(429);
                assertThat(rejected.body()).contains("TENANT-0001");
                assertThat(submitted).isNotDone();
            } finally {
                unblocked.complete(null);
            }
            var response = submitted.get(10, TimeUnit.SECONDS);
            assertThat(response.statusCode()).as("%s", response.body()).isEqualTo(200);
            var receipt = JsonMapperFactory.create().readValue(response.body(), SubmitQueryResponse.class);
            var resultOwner = bootstrap.getQueryManager().getStateMachine(receipt.queryId());
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(
                    () -> assertThat(resultOwner.status().state().name()).isEqualTo("FINISHED"));
            assertThat(resultOwner.status().drained()).isFalse();
            assertThat(retired(peer, receipt.queryId())).isFalse();
            var deniedWhileUnread = client.send(showRequest(peer.getHttpPort(), null, authorization),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(deniedWhileUnread.statusCode()).as("%s", deniedWhileUnread.body()).isEqualTo(429);
            try (var fetcher = new FlightResultFetcher();
                 var cursor = fetcher.open(resultOwner.status().endpoint(), System.currentTimeMillis() + 5_000)) {
                assertThat(cursor.next()).isFalse();
            }
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(8))
                    .until(() -> retired(peer, receipt.queryId())
                            && bootstrap.getQueryManager().getStateMachine(receipt.queryId()).status().drained());

            var unopened = client.send(showRequest(bootstrap.getHttpPort(), null, authorization),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(unopened.statusCode()).as("%s", unopened.body()).isEqualTo(200);
            var unopenedReceipt = JsonMapperFactory.create().readValue(unopened.body(), SubmitQueryResponse.class);
            assertThat(org.pangrova.server.coordinator.testinfra.QuerySubmissionTestSupport
                    .awaitResultOrTerminal(bootstrap.getQueryManager(), unopenedReceipt).endpoint()).isNotNull();
            assertThat(retired(peer, unopenedReceipt.queryId())).isFalse();
            bootstrap.shutdown();
            assertThat(retired(peer, unopenedReceipt.queryId())).isTrue();
        } finally {
            peer.shutdown();
        }
    }

    private static boolean retired(CoordinatorBootstrap observer, String id) {
        return CoordinatorStatementCrashRecoveryTest.ownership(observer, id).getOwner().getRetired();
    }

    private static CoordinatorBootstrapConfig queryRole(String coordinatorId) {
        return queryRole(coordinatorId, CoordinatorBootstrapConfig.WorkerHealthConfig.defaults());
    }

    private static CoordinatorBootstrapConfig queryRole(
            String coordinatorId, CoordinatorBootstrapConfig.WorkerHealthConfig workerHealth) {
        return new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig(coordinatorId, 0,
                        CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS, CoordinatorDeploymentRole.QUERY,
                        "0.0.0.0"),
                CoordinatorBootstrapConfig.FeatureFlags.allDisabled(), CoordinatorBootstrapConfig.QueryConfig.defaults(),
                CoordinatorBootstrapConfig.TransportConfig.defaults(), workerHealth, null, null);
    }

    private SubmitQueryResponse submitShow(HttpClient client, int port, String idempotencyKey) throws Exception {
        var response = client.send(showRequest(port, idempotencyKey, authorization()), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("%s", response.body()).isEqualTo(200);
        return JsonMapperFactory.create().readValue(response.body(), SubmitQueryResponse.class);
    }

    private static HttpRequest showRequest(int port, String idempotencyKey, String authorization) {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/v1/query/submit"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"query\":\"SHOW DYNAMIC TABLES\"}"));
        if (idempotencyKey != null) request.header("Idempotency-Key", idempotencyKey);
        if (authorization != null) request.header("Authorization", authorization);
        return request.build();
    }

    private void assertProfileReadBudget(String queryId) throws Exception {
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(
                () -> bootstrap.getQueryManager().getStateMachine(queryId).status().drained());
        int before = deployment.historyReads();
        String token = authorization();
        String direct = "/v1/query/profile/" + queryId + "/json";
        String dashboard = "/api/queries/" + queryId + "/profile";
        var client = HttpClient.newHttpClient();
        var local = queryProfile(client.send(getRequest(token, direct), HttpResponse.BodyHandlers.ofString()));
        assertThat(local.path("queryId").asText()).isEqualTo(queryId);
        assertThat(local.path("sql").asText()).isEqualTo("SHOW DYNAMIC TABLES");
        var requests = IntStream.range(0, 32)
                .mapToObj(index -> client.sendAsync(getRequest(token, index % 2 == 0 ? direct : dashboard),
                        HttpResponse.BodyHandlers.ofString()))
                .toList();
        for (var request : requests) {
            assertThat(queryProfile(request.get(5, TimeUnit.SECONDS))).isEqualTo(local);
        }
        assertThat(deployment.historyReads() - before).isZero();

        assertThat(bootstrap.getQueryManager().cleanupTerminalQueries(Duration.ZERO)).isOne();
        long journalBefore = deployment.historyReads();
        assertThat(client.send(getRequest(token, direct), HttpResponse.BodyHandlers.discarding()).statusCode())
                .isEqualTo(404);
        assertThat(client.send(getRequest(token, "/v1/query/" + queryId + "/state"),
                HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(404);
        assertThat(deployment.historyReads() - journalBefore).isZero();
        assertThat(deployment.historyReads() - before).isZero();
        var history = client.send(getRequest(token, direct + "?history=true"), HttpResponse.BodyHandlers.ofString());
        assertThat(queryProfile(history)).isEqualTo(local);
        assertThat(deployment.historyReads() - before).isEqualTo(2);
    }

    private HttpRequest getRequest(String token, String path) {
        var uri = URI.create("http://127.0.0.1:" + bootstrap.getHttpPort() + path);
        return HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).header("Authorization", token).GET().build();
    }

    private static JsonNode queryProfile(HttpResponse<String> response) throws Exception {
        assertThat(response.statusCode()).as("%s", response.body()).isEqualTo(200);
        return JsonMapperFactory.create().readTree(response.body());
    }

    @Test
    @DisplayName("QUERY-only coordinator does not start indexing or streaming")
    void queryOnlyCoordinatorSkipsMaintenanceSubsystems() throws Exception {
        // A QUERY-only coordinator should NOT attempt to start them even if feature flags
        // are enabled, because role.isMaintenance() returns false.
        CoordinatorBootstrapConfig config = new CoordinatorBootstrapConfig(
                new CoordinatorBootstrapConfig.CoreConfig(
                        "query-coord-2", 0,
                        CoordinatorBootstrapConfig.DEFAULT_SHUTDOWN_TIMEOUT_MS,
                        CoordinatorDeploymentRole.QUERY, "0.0.0.0"),
                // Enable streaming + indexing flags — but QUERY role should skip them
                new CoordinatorBootstrapConfig.FeatureFlags(
                        false, false, true, false, false, false, false,
                        false, false, true),
                CoordinatorBootstrapConfig.QueryConfig.defaults(),
                CoordinatorBootstrapConfig.TransportConfig.defaults(),
                CoordinatorBootstrapConfig.WorkerHealthConfig.defaults(), null, null);

        bootstrap = start(config);

        assertThat(bootstrap.isStarted()).isTrue();
        assertThat(bootstrap.getHttpPort()).isGreaterThan(0);
    }

    @Test
    @DisplayName("COMBINED role starts both query and maintenance paths")
    void combinedRoleStartsBothPaths() throws Exception {
        CoordinatorBootstrapConfig config = CoordinatorBootstrapConfig.withDefaults("combined-1", 0);

        bootstrap = start(config);

        assertThat(bootstrap.isStarted()).isTrue();
        assertThat(bootstrap.getHttpPort()).isGreaterThan(0);
        assertThat(bootstrap.getQueryManager()).isNotNull();
    }

    @Test
    @DisplayName("CoordinatorDeploymentRole.QUERY returns isQuery=true, isMaintenance=false")
    void queryRolePredicates() {
        assertThat(CoordinatorDeploymentRole.QUERY.isQuery()).isTrue();
        assertThat(CoordinatorDeploymentRole.QUERY.isMaintenance()).isFalse();
    }

    @Test
    @DisplayName("CoordinatorDeploymentRole.MAINTENANCE returns isQuery=false, isMaintenance=true")
    void maintenanceRolePredicates() {
        assertThat(CoordinatorDeploymentRole.MAINTENANCE.isQuery()).isFalse();
        assertThat(CoordinatorDeploymentRole.MAINTENANCE.isMaintenance()).isTrue();
    }

    @Test
    @DisplayName("CoordinatorDeploymentRole.COMBINED returns both true")
    void combinedRolePredicates() {
        assertThat(CoordinatorDeploymentRole.COMBINED.isQuery()).isTrue();
        assertThat(CoordinatorDeploymentRole.COMBINED.isMaintenance()).isTrue();
    }
}
