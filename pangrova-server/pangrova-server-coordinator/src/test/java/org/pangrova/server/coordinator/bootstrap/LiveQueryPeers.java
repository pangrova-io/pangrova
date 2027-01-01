package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.databind.JsonNode;
import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.QueryStatusResponse;
import org.pangrova.common.client.query.SubmitQueryResponse;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.common.enums.ResultDisposition;
import org.pangrova.coordinator.testinfra.SignedOidcIssuer;
import org.pangrova.server.coordinator.http.endpoint.LiveReceiptRecovery;
import org.pangrova.transport.client.FlightResultFetcher;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Qualified against two independently enrolled live QUERY hosts and the same Rust journal. */
public final class LiveQueryPeers {
    private static final String WORKER_TOKEN = "test-worker-shared-service-credential";
    private static final String PEER_KEY = "test-query-peer-signing-credential-distinct-from-workers";

    public interface Calls {
        long lookups();
        long admissions();
        long statementStarts();
    }

    private LiveQueryPeers() {}

    public static void verify(LiveMetaQueryHost.Configuration writer, LiveMetaQueryHost.Configuration router,
            Calls calls, BiConsumer<QueryOwnerEndpoint, QueryOwnerEndpoint> check) throws Exception {
        try (var issuer = new SignedOidcIssuer()) {
            var receipts = new LiveReceiptRecovery(PEER_KEY);
            var http = HttpClient.newHttpClient();
            String alice = "Bearer " + issuer.token("pangrova", true, "lake-owner");
            String bob = "Bearer " + issuer.token("pangrova", true, "bob");
            LiveMetaQueryHost.withHost("query-ingress", router, receipts, 0, WORKER_TOKEN, List.of(),
                    issuer, (ingress, ingressId, ingressIssuer) -> {
                        int port = ingress.getHttpPort();
                        var receipt = LiveMetaQueryHost.withHost("query-owner", writer, receipts, 0, WORKER_TOKEN,
                                List.of(), issuer, (owner, ownerId, ownerIssuer) -> {
                                    check.accept(owner.queryOwnerEndpoint(owner.getHttpPort()),
                                            ingress.queryOwnerEndpoint(port));
                                    exerciseWaitsAndProfiles(http, owner, port, alice, bob, calls);
                                    verifyActiveCancellation(http, owner, port, alice);
                                    return drainOriginal(http, owner, port, alice, bob, calls);
                                });
                        verifyRecovery(http, port, alice, receipt, calls);
                        return receipt;
                    });
        }
    }

    private static SubmitQueryResponse drainOriginal(HttpClient http, CoordinatorBootstrap owner, int ingressPort,
            String alice, String bob, Calls calls) throws Exception {
        SubmitQueryResponse receipt;
        try (var barrier = new AcceptedQueryBarrier(owner.getQueryManager())) {
            receipt = submit(http, owner.getHttpPort(), "recover-original-receipt", alice);
            barrier.requirePlanning(receipt);
            String path = recovery(receipt);
            String ticket = receipt.ownerEndpoint().routeTicket();
            long before = calls.lookups();
            assertThat(read(http, ingressPort, path, bob, ticket).statusCode()).isEqualTo(404);
            assertThat(read(http, ingressPort, path, alice, ticket + "x").statusCode()).isEqualTo(404);
            assertThat(calls.lookups() - before).isZero();
            var pending = read(http, ingressPort, path, alice, ticket);
            assertThat(pending.statusCode()).as("%s", pending.body()).isEqualTo(503);
            assertThat(pending.body()).contains("QUERY_RECOVERY_PENDING");
            assertThat(calls.lookups() - before).isEqualTo(1);
            barrier.requirePlanning(receipt);
        }

        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(8)).untilAsserted(() -> {
            var state = owner.getQueryManager().getStateMachine(receipt.queryId()).status();
            assertThat(state.endpoint()).isNotNull();
        });
        var stateMachine = owner.getQueryManager().getStateMachine(receipt.queryId());
        try (var fetcher = new FlightResultFetcher();
             var cursor = fetcher.open(stateMachine.status().endpoint(), System.currentTimeMillis() + 5_000)) {
            assertThat(cursor.columns()).isNotEmpty();
            assertThat(cursor.next()).isFalse();
        }
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(8)).until(
                () -> stateMachine.status().drained());
        return receipt;
    }

    private static void verifyRecovery(HttpClient http, int ingressPort, String alice, SubmitQueryResponse receipt,
            Calls calls) throws Exception {
        String ticket = receipt.ownerEndpoint().routeTicket();
        long before = calls.lookups();
        var live = read(http, ingressPort, status(receipt) + "?afterVersion=0", alice, ticket);
        assertThat(live.statusCode()).as("%s", live.body()).isEqualTo(503);
        assertThat(live.body()).contains("QUERY_OWNER_UNAVAILABLE");
        assertThat(calls.lookups() - before).isZero();
        var reply = read(http, ingressPort, recovery(receipt), alice, ticket);
        assertThat(reply.statusCode()).as("%s", reply.body()).isEqualTo(200);
        var terminal = JsonMapperFactory.shared().readValue(reply.body(), QueryStatusResponse.class);
        assertThat(terminal.queryId()).isEqualTo(receipt.queryId());
        assertThat(terminal.state()).isEqualTo("FINISHED");
        assertThat(terminal.recovered()).isTrue();
        assertThat(terminal.resultDisposition()).isEqualTo(ResultDisposition.UNAVAILABLE);
        assertThat(calls.lookups() - before).isEqualTo(1);
        System.out.println("PASS exact receipt after owner retirement, no live reroute");
    }

    private static String recovery(SubmitQueryResponse receipt) {
        return "/v1/query/" + receipt.queryId() + "/receipt-recovery";
    }

    private static HttpResponse<String> read(HttpClient http, int port, String path, String auth, String ticket)
            throws Exception {
        return http.send(control(port, path, auth, ticket).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void exerciseWaitsAndProfiles(HttpClient http, CoordinatorBootstrap owner, int ingressPort,
            String alice, String bob, Calls calls) throws Exception {
        long fencedWrites = calls.admissions();
        long statementStarts = calls.statementStarts();
        SubmitQueryResponse receipt;
        try (var barrier = new AcceptedQueryBarrier(owner.getQueryManager())) {
            receipt = submit(http, owner.getHttpPort(), "peer-observe", alice);
            assertThat(calls.admissions() - fencedWrites).isEqualTo(1);
            barrier.requirePlanning(receipt);
            String observer = UUID.randomUUID().toString();
            String path = status(receipt) + "?afterVersion=0&waitMs=5000&until=RESULT_OR_TERMINAL";
            var wait = control(ingressPort, path, alice, receipt.ownerEndpoint().routeTicket())
                    .header("X-Pangrova-Query-Observer", observer).GET().build();
            var first = http.sendAsync(wait, HttpResponse.BodyHandlers.ofString());
            var second = http.sendAsync(wait, HttpResponse.BodyHandlers.ofString());
            var duplicate = (HttpResponse<?>) CompletableFuture.anyOf(first, second).get(4, TimeUnit.SECONDS);
            assertThat(duplicate.statusCode()).as("%s", duplicate.body()).isEqualTo(409);
            assertThat(duplicate.body().toString()).contains("QUERY_STATUS_WAIT_EXISTS");
            var admitted = first.isDone() && first.join().statusCode() == 409 ? second : first;
            barrier.close();
            barrier.requireResumed();
            var ready = admitted.get(8, TimeUnit.SECONDS);
            assertThat(ready.statusCode()).as("%s", ready.body()).isEqualTo(200);
            var status = JsonMapperFactory.shared().readValue(ready.body(), QueryStatusResponse.class);
            assertThat(status.queryId()).isEqualTo(receipt.queryId());
            try (var fetcher = new FlightResultFetcher();
                 var cursor = fetcher.open(status.resultEndpoint(), System.currentTimeMillis() + 5_000)) {
                assertThat(cursor.columns()).isNotEmpty();
                assertThat(cursor.next()).isFalse();
            }
        }

        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(
                () -> owner.getQueryManager().getStateMachine(receipt.queryId()).status().drained());
        assertThat(calls.statementStarts() - statementStarts).isEqualTo(1);
        var registered = owner.queryOwnerEndpoint(owner.getHttpPort());
        assertThat(receipt.ownerEndpoint().coordinatorId()).isEqualTo(registered.coordinatorId());
        assertThat(receipt.ownerEndpoint().port()).isEqualTo(registered.port());
        assertThat(receipt.ownerEndpoint().incarnation()).isEqualTo(registered.incarnation());
        assertThat(submit(http, ingressPort, "peer-observe", alice)).isEqualTo(receipt);
        assertThat(calls.admissions() - fencedWrites).isEqualTo(1);
        assertThat(calls.statementStarts() - statementStarts).isEqualTo(1);
        System.out.println("PASS exact cross-host replay, one journal admission and one work reservation");
        assertReadBudget(http, calls, ingressPort, alice, receipt);
        assertUnauthorizedRoutes(http, ingressPort, alice, bob, receipt);
        assertLocalQueryVisibility(http, owner.getHttpPort(), receipt.queryId(), alice, bob);
        System.out.println("PASS 32 routed reads without journal lookups, tenant and credential denial");
    }

    private static void assertLocalQueryVisibility(HttpClient http, int port, String queryId, String alice, String bob)
            throws Exception {
        String listPath = "/v1/query-status?pageSize=1";
        String detailPath = "/v1/query-status/" + queryId;
        String stagesPath = detailPath + "/stages";
        var page = readLocalStatus(http, port, listPath, alice);
        assertThat(page.path("totalCount").asInt(-1)).isEqualTo(1);
        assertThat(page.hasNonNull("nextPageToken")).isFalse();
        assertThat(page.path("queries").size()).isEqualTo(1);
        assertThat(page.at("/queries/0/queryId").asText()).isEqualTo(queryId);
        assertThat(page.at("/queries/0/state").asText()).isEqualTo("FINISHED");

        var detail = readLocalStatus(http, port, detailPath, alice);
        assertThat(detail.path("queryId").asText()).isEqualTo(queryId);
        assertThat(detail.path("state").asText()).isEqualTo("FINISHED");
        assertThat(detail.path("terminal").asBoolean()).isTrue();
        var stages = readLocalStatus(http, port, stagesPath, alice);
        assertThat(stages.path("queryId").asText()).isEqualTo(queryId);
        assertThat(stages.path("queryState").asText()).isEqualTo("FINISHED");
        assertThat(stages.path("stages").isArray()).isTrue();
        assertThat(stages.path("stages").size()).isEqualTo(detail.path("stageCount").asInt(-1));

        var hidden = readLocalStatus(http, port, listPath, bob);
        assertThat(hidden.path("totalCount").asInt(-1)).isZero();
        assertThat(hidden.hasNonNull("nextPageToken")).isFalse();
        assertThat(hidden.path("queries").isArray()).isTrue();
        assertThat(hidden.path("queries").size()).isZero();
        assertThat(read(http, port, detailPath, bob, null).statusCode()).isEqualTo(404);
        assertThat(read(http, port, stagesPath, bob, null).statusCode()).isEqualTo(404);
    }

    private static JsonNode readLocalStatus(HttpClient http, int port, String path, String authorization)
            throws Exception {
        var response = read(http, port, path, authorization, null);
        assertThat(response.statusCode()).as("%s: %s", path, response.body()).isEqualTo(200);
        return JsonMapperFactory.shared().readTree(response.body());
    }

    private static void assertReadBudget(HttpClient http, Calls calls, int ingressPort,
            String alice, SubmitQueryResponse receipt) throws Exception {
        long before = calls.lookups();
        String ticket = receipt.ownerEndpoint().routeTicket();
        var requests = IntStream.range(0, 32).mapToObj(index -> {
            String path = switch (index % 3) {
                case 0 -> status(receipt);
                case 1 -> "/v1/query/profile/" + receipt.queryId() + "/json";
                default -> "/api/queries/" + receipt.queryId() + "/profile";
            };
            return http.sendAsync(control(ingressPort, path, alice, ticket).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
        }).toList();
        for (var request : requests) {
            var reply = request.get(8, TimeUnit.SECONDS);
            assertThat(reply.statusCode()).as("%s", reply.body()).isEqualTo(200);
            assertThat(reply.body()).contains(receipt.queryId());
        }
        assertThat(calls.lookups() - before).isZero();
    }

    private static void assertUnauthorizedRoutes(HttpClient http, int ingressPort, String alice, String bob,
            SubmitQueryResponse receipt) throws Exception {
        String ticket = receipt.ownerEndpoint().routeTicket();
        assertThat(http.send(control(ingressPort, status(receipt), bob, ticket).GET().build(),
                HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(404);
        String corrupted = (ticket.charAt(0) == 'A' ? "B" : "A") + ticket.substring(1);
        assertThat(http.send(control(ingressPort, status(receipt), alice, corrupted).GET().build(),
                HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(404);
        assertThat(http.send(control(ingressPort, status(receipt), null, ticket).GET().build(),
                HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(401);
        var worker = control(ingressPort, "/v1/internal/query-peer", "Bearer " + WORKER_TOKEN, null)
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString("{}")).build();
        assertThat(http.send(worker, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(403);
    }

    private static void verifyActiveCancellation(HttpClient http, CoordinatorBootstrap owner, int ingressPort,
            String alice) throws Exception {
        try (var barrier = new AcceptedQueryBarrier(owner.getQueryManager())) {
            var receipt = submit(http, owner.getHttpPort(), "peer-cancel", alice);
            barrier.requirePlanning(receipt);
            var cancel = http.send(control(ingressPort, "/v1/query/" + receipt.queryId() + "/cancel",
                            alice, receipt.ownerEndpoint().routeTicket()).POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(cancel.statusCode()).as("%s", cancel.body()).isEqualTo(202);
            assertThat(cancel.body()).contains("CANCEL_ACCEPTED");
            barrier.close();
            barrier.requireResumed();
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                var status = owner.getQueryManager().getStateMachine(receipt.queryId()).status();
                assertThat(status.state().name()).isEqualTo("CANCELLED");
                assertThat(status.drained()).isTrue();
            });
        }
    }

    private static SubmitQueryResponse submit(HttpClient http, int ownerPort, String key, String authorization)
            throws Exception {
        var request = control(ownerPort, "/v1/query/submit", authorization, null)
                .header("Idempotency-Key", key).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"query\":\"SHOW CATALOGS\"}")).build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("%s", response.body()).isEqualTo(200);
        var receipt = JsonMapperFactory.shared().readValue(response.body(), SubmitQueryResponse.class);
        assertThat(receipt.ownerEndpoint().routeTicket()).isNotBlank();
        return receipt;
    }

    private static String status(SubmitQueryResponse receipt) {
        return "/v1/query/" + receipt.queryId() + "/state";
    }

    private static HttpRequest.Builder control(int port, String path, String auth, String ticket) {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(10));
        if (auth != null) request.header("Authorization", auth);
        if (ticket != null) request.header(QueryOwnerEndpoint.ROUTE_HEADER, ticket);
        return request;
    }
}
